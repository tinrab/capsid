use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};

use anyhow::{Context as _, Error, Result, ensure};
use cargo_metadata::{MetadataCommand, Package, TargetKind};
use globset::GlobSet;
use walkdir::WalkDir;

use super::{
    cli::Options,
    config::{self, Config},
    diagnostic::{Failure, Report},
};

pub(crate) struct SourceFile {
    pub path: PathBuf,

    pub is_test: bool,

    pub is_crate_root: bool,
}

pub(crate) struct Workspace {
    pub root: PathBuf,

    pub config: Config,

    pub files: Vec<SourceFile>,

    pub report: Report,
}

pub(crate) fn discover(options: &Options) -> Result<Workspace> {
    let mut command = MetadataCommand::new();
    command.no_deps().other_options(vec!["--locked".into()]);
    if let Some(path) = &options.manifest_path {
        let path = path
            .canonicalize()
            .with_context(|| format!("locating manifest {}", path.display()))?;
        command
            .current_dir(path.parent().context("manifest has no parent")?)
            .manifest_path(path);
    }

    let metadata = command.exec().context("discovering Cargo workspace")?;
    let root = metadata.workspace_root.into_std_path_buf();
    let target = metadata.target_directory.into_std_path_buf();
    let config = Config::parse(&metadata.workspace_metadata)?;
    let exclusions = config.exclusions()?;

    let members: Vec<_> = metadata
        .packages
        .iter()
        .filter(|package| metadata.workspace_members.contains(&package.id))
        .collect();
    for name in &options.packages {
        ensure!(
            members.iter().any(|package| package.name.as_str() == name),
            "unknown workspace package: {name}"
        );
    }

    let mut index = SourceIndex::default();
    for package in members.iter().filter(|package| {
        options.packages.is_empty()
            || options
                .packages
                .iter()
                .any(|name| name == package.name.as_str())
    }) {
        collect_package(package, &root, &target, &exclusions, &mut index)?;
    }

    index.report.summary.skipped += index.skipped_directories.len();
    Ok(Workspace {
        root,
        config,
        files: index
            .files
            .into_iter()
            .map(|(path, (is_test, is_crate_root))| SourceFile {
                path,
                is_test,
                is_crate_root,
            })
            .collect(),
        report: index.report,
    })
}

#[derive(Default)]
struct SourceIndex {
    files: BTreeMap<PathBuf, (bool, bool)>,

    report: Report,

    visited: BTreeSet<PathBuf>,

    skipped_directories: BTreeSet<PathBuf>,
}

fn collect_package(
    package: &Package,
    root: &Path,
    target: &Path,
    exclusions: &GlobSet,
    index: &mut SourceIndex,
) -> Result<()> {
    let package_root = package
        .manifest_path
        .parent()
        .context("package manifest has no parent")?
        .as_std_path();
    // Cargo can retain `..` in custom target paths. Resolve them before
    // checking ownership, otherwise an external target looks package-local.
    let mut targets = Vec::new();
    for target in &package.targets {
        match target.src_path.as_std_path().canonicalize() {
            Ok(path) => targets.push((path, target.kind.contains(&TargetKind::Test))),
            Err(error) => {
                let path = target.src_path.as_std_path();
                index.report.failures.push(Failure::new(
                    path.strip_prefix(root).unwrap_or(path),
                    Error::from(error).context("locating target source"),
                ));
            }
        }
    }

    let test_targets: BTreeSet<_> = targets
        .iter()
        .filter(|(_, test)| *test)
        .map(|(path, _)| path.as_path())
        .collect();
    let production_targets: BTreeSet<_> = targets
        .iter()
        .filter(|(_, test)| !*test)
        .map(|(path, _)| path.as_path())
        .collect();
    let mut roots = BTreeSet::from([package_root.to_owned()]);
    for (target, _) in &targets {
        if !target.starts_with(package_root) {
            roots.insert(
                target
                    .parent()
                    .context("target source has no parent")?
                    .to_owned(),
            );
        }
    }

    let walk = PackageWalk {
        package_root,
        root,
        target,
        exclusions,
        test_targets,
        production_targets,
    };
    for scan_root in roots {
        walk.collect(&scan_root, index);
    }
    Ok(())
}

struct PackageWalk<'a> {
    package_root: &'a Path,

    root: &'a Path,

    target: &'a Path,

    exclusions: &'a GlobSet,

    test_targets: BTreeSet<&'a Path>,

    production_targets: BTreeSet<&'a Path>,
}

impl PackageWalk<'_> {
    fn excluded(&self, path: &Path) -> bool {
        let relative = path.strip_prefix(self.root).unwrap_or(path);
        path.starts_with(self.target)
            || config::default_excluded(relative)
            || self.exclusions.is_match(relative)
    }

    fn collect(&self, scan_root: &Path, index: &mut SourceIndex) {
        for entry in WalkDir::new(scan_root)
            .follow_links(false)
            .into_iter()
            .filter_entry(|entry| {
                let path = entry.path();
                if entry.depth() == 0 || !entry.file_type().is_dir() {
                    return true;
                }

                // A nested package is visited through its own workspace membership.
                if path.join("Cargo.toml").is_file() {
                    return false;
                }

                let excluded = self.excluded(path);
                if excluded {
                    index.skipped_directories.insert(path.to_owned());
                }
                !excluded
            })
        {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) => {
                    let path = error.path().unwrap_or(scan_root);
                    let path = path.strip_prefix(self.root).unwrap_or(path).to_owned();
                    index.report.failures.push(Failure::new(&path, error));
                    continue;
                }
            };
            let path = entry.path();
            if entry.file_type().is_dir() {
                continue;
            }

            if entry.file_type().is_symlink() {
                if index.visited.insert(path.to_owned()) {
                    index.report.summary.skipped += 1;
                }

                continue;
            }

            if path.extension().is_none_or(|extension| extension != "rs") {
                continue;
            }

            let first_visit = index.visited.insert(path.to_owned());
            if self.excluded(path) {
                if first_visit {
                    index.report.summary.skipped += 1;
                }

                continue;
            }

            let is_test = (path
                .strip_prefix(self.package_root)
                .is_ok_and(|relative| relative.starts_with("tests"))
                || self.test_targets.contains(path))
                && !self.production_targets.contains(path);
            let is_crate_root =
                self.test_targets.contains(path) || self.production_targets.contains(path);
            index
                .files
                .entry(path.to_owned())
                .and_modify(|(test, crate_root)| {
                    *test &= is_test;
                    *crate_root |= is_crate_root;
                })
                .or_insert((is_test, is_crate_root));
        }
    }
}
