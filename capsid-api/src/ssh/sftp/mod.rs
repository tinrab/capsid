use std::{collections::HashMap, future};

use capsid_core::{Category, ErrorReport, units::SECOND_MS};
use capsid_error::{Error, Result};
use capsid_model::files::{FsOperation, FsReply};
use capsid_protocol::fs::{Entry, Kind, MAX_DATA_BYTES, MAX_MODE, Times};
use russh_sftp::{
    protocol::{
        Attrs, Data, File, FileAttributes, Handle, Name, OpenFlags, Packet, Status, StatusCode,
        Version,
    },
    server::Handler,
};

use crate::ssh::Authorized;

// The only extension served: a rename that replaces its target, which
// OpenSSH's `sftp` uses when the server offers it.
const POSIX_RENAME: &str = "posix-rename@openssh.com";

// What `sshd`'s default umask takes from the mode a client asks for on a file
// or directory it makes.
const UMASK: u32 = 0o022;

const TYPE_FILE: u32 = 0o100_000;

const TYPE_DIRECTORY: u32 = 0o040_000;

const TYPE_SYMLINK: u32 = 0o120_000;

// What a handle names.
#[derive(Debug, PartialEq, Eq)]
enum Opened {
    File {
        path: String,

        append: bool,
    },

    // A listing goes on after the name it reached; `None` with `done` once
    // the last page is out.
    Directory {
        path: String,

        after: Option<String>,

        done: bool,
    },
}

// The `sftp` subsystem of one channel, on the sandbox's files through the
// `fs` operations, one request at a time.
pub(crate) struct Sftp {
    authorized: Authorized,

    handles: HashMap<String, Opened>,

    next: u64,
}

impl Sftp {
    pub(crate) fn new(authorized: Authorized) -> Self {
        Self {
            authorized,
            handles: HashMap::new(),
            next: 0,
        }
    }

    async fn call(&self, operation: FsOperation) -> Result<FsReply> {
        self.authorized
            .state
            .file_operation(self.authorized.instance.clone(), None, operation)
            .await
    }

    async fn entry(&self, path: &str, follow: bool) -> Result<Entry> {
        let operation = FsOperation::Stat {
            path: path.to_owned(),
            follow,
        };
        match self.call(operation).await? {
            FsReply::Stat { entry } => Ok(entry),
            _ => Err(Error::internal("a stat answered with something else")),
        }
    }

    // Whether something is at the path; a lookup that fails says neither.
    async fn exists(&self, path: &str) -> Result<bool> {
        match self.entry(path, false).await {
            Ok(_) => Ok(true),
            Err(error) if error.is_not_found() => Ok(false),
            Err(error) => Err(error),
        }
    }

    async fn attrs(&self, id: u32, path: &str, follow: bool) -> Result<Attrs, StatusCode> {
        let entry = self.entry(path, follow).await.map_err(code)?;
        Ok(Attrs {
            id,
            attrs: attributes(&entry),
        })
    }

    // Removes a file, or with `directory` an empty directory, after checking
    // which it is, since one `fs` remove takes either.
    async fn remove_kind(&self, id: u32, path: String, directory: bool) -> Status {
        let entry = match self.entry(&path, false).await {
            Ok(entry) => entry,
            Err(error) => return failed(id, &error),
        };
        match (entry.kind == Kind::Directory, directory) {
            (true, false) => status(id, StatusCode::Failure, &format!("{path} is a directory")),
            (false, true) => status(
                id,
                StatusCode::Failure,
                &format!("{path} isn't a directory"),
            ),
            _ => {
                let operation = FsOperation::Remove {
                    path,
                    recursive: false,
                    missing_ok: false,
                };
                self.done(id, operation).await
            }
        }
    }

    async fn done(&self, id: u32, operation: FsOperation) -> Status {
        reply(id, self.call(operation).await.map(drop))
    }

    async fn set(&self, id: u32, path: String, attrs: FileAttributes) -> Status {
        if attrs.uid.is_some() || attrs.gid.is_some() {
            return status(
                id,
                StatusCode::OpUnsupported,
                "the gateway doesn't change owners",
            );
        }

        let times = match (attrs.atime, attrs.mtime) {
            (Some(accessed), Some(modified)) => Some(Times {
                accessed_ms: i64::from(accessed) * SECOND_MS.cast_signed(),
                modified_ms: i64::from(modified) * SECOND_MS.cast_signed(),
            }),
            _ => None,
        };
        let mode = attrs.permissions.map(|mode| mode & MAX_MODE);
        if mode.is_none() && attrs.size.is_none() && times.is_none() {
            return ok(id);
        }

        let operation = FsOperation::Set {
            path,
            mode,
            size: attrs.size,
            times,
        };
        self.done(id, operation).await
    }

    fn keep(&mut self, opened: Opened) -> String {
        self.next += 1;
        let handle = self.next.to_string();
        self.handles.insert(handle.clone(), opened);
        handle
    }

    fn file(&self, handle: &str) -> Result<(&str, bool), StatusCode> {
        match self.handles.get(handle) {
            Some(Opened::File { path, append }) => Ok((path, *append)),
            _ => Err(StatusCode::Failure),
        }
    }

    fn path(&self, handle: &str) -> Result<&str, StatusCode> {
        match self.handles.get(handle) {
            Some(Opened::File { path, .. } | Opened::Directory { path, .. }) => Ok(path),
            None => Err(StatusCode::Failure),
        }
    }
}

impl Handler for Sftp {
    type Error = StatusCode;

    fn unimplemented(&self) -> StatusCode {
        StatusCode::OpUnsupported
    }

    fn init(
        &mut self,
        _version: u32,
        _extensions: HashMap<String, String>,
    ) -> impl Future<Output = Result<Version, StatusCode>> + Send {
        let mut version = Version::new();
        version
            .extensions
            .insert(POSIX_RENAME.to_owned(), "1".to_owned());
        future::ready(Ok(version))
    }

    fn realpath(
        &mut self,
        id: u32,
        path: String,
    ) -> impl Future<Output = Result<Name, StatusCode>> + Send {
        future::ready(Ok(Name {
            id,
            files: vec![File::dummy(normalize(&path))],
        }))
    }

    async fn stat(&mut self, id: u32, path: String) -> Result<Attrs, StatusCode> {
        self.attrs(id, &normalize(&path), true).await
    }

    async fn lstat(&mut self, id: u32, path: String) -> Result<Attrs, StatusCode> {
        self.attrs(id, &normalize(&path), false).await
    }

    async fn fstat(&mut self, id: u32, handle: String) -> Result<Attrs, StatusCode> {
        let path = self.path(&handle)?.to_owned();
        self.attrs(id, &path, true).await
    }

    async fn open(
        &mut self,
        id: u32,
        filename: String,
        flags: OpenFlags,
        attrs: FileAttributes,
    ) -> Result<Handle, StatusCode> {
        let path = normalize(&filename);
        let create = flags.contains(OpenFlags::CREATE);
        if create && flags.contains(OpenFlags::EXCLUDE) && self.exists(&path).await.map_err(code)? {
            return Err(StatusCode::Failure);
        }

        let writes = flags.intersects(OpenFlags::WRITE | OpenFlags::APPEND);
        if writes || create || flags.contains(OpenFlags::TRUNCATE) {
            // A write of nothing makes, cuts, or checks the file as asked.
            let operation = FsOperation::Write {
                path: path.clone(),
                offset: 0,
                data: Vec::new(),
                create,
                truncate: flags.contains(OpenFlags::TRUNCATE),
                mode: attrs.permissions.map(created),
            };
            self.call(operation).await.map_err(code)?;
        } else if self.entry(&path, true).await.map_err(code)?.kind == Kind::Directory {
            return Err(StatusCode::Failure);
        }

        let opened = Opened::File {
            path,
            append: flags.contains(OpenFlags::APPEND),
        };
        Ok(Handle {
            id,
            handle: self.keep(opened),
        })
    }

    fn close(
        &mut self,
        id: u32,
        handle: String,
    ) -> impl Future<Output = Result<Status, StatusCode>> + Send {
        future::ready(
            self.handles
                .remove(&handle)
                .map(|_| ok(id))
                .ok_or(StatusCode::Failure),
        )
    }

    async fn read(
        &mut self,
        id: u32,
        handle: String,
        offset: u64,
        length: u32,
    ) -> Result<Data, StatusCode> {
        let (path, _) = self.file(&handle)?;
        let operation = FsOperation::Read {
            path: path.to_owned(),
            offset,
            length: u64::from(length).min(MAX_DATA_BYTES),
        };
        match self.call(operation).await.map_err(code)? {
            FsReply::Read { data, .. } if data.is_empty() => Err(StatusCode::Eof),
            FsReply::Read { data, .. } => Ok(Data { id, data }),
            _ => Err(StatusCode::Failure),
        }
    }

    async fn write(
        &mut self,
        id: u32,
        handle: String,
        offset: u64,
        data: Vec<u8>,
    ) -> Result<Status, StatusCode> {
        let (path, append) = self.file(&handle)?;
        let path = path.to_owned();
        let offset = if append {
            match self.entry(&path, true).await {
                Ok(entry) => entry.size,
                Err(error) => return Ok(failed(id, &error)),
            }
        } else {
            offset
        };
        let operation = FsOperation::Write {
            path,
            offset,
            data,
            create: false,
            truncate: false,
            mode: None,
        };
        Ok(self.done(id, operation).await)
    }

    async fn setstat(
        &mut self,
        id: u32,
        path: String,
        attrs: FileAttributes,
    ) -> Result<Status, StatusCode> {
        Ok(self.set(id, normalize(&path), attrs).await)
    }

    async fn fsetstat(
        &mut self,
        id: u32,
        handle: String,
        attrs: FileAttributes,
    ) -> Result<Status, StatusCode> {
        let path = self.path(&handle)?.to_owned();
        Ok(self.set(id, path, attrs).await)
    }

    async fn opendir(&mut self, id: u32, path: String) -> Result<Handle, StatusCode> {
        let path = normalize(&path);
        if self.entry(&path, true).await.map_err(code)?.kind != Kind::Directory {
            return Err(StatusCode::Failure);
        }

        let opened = Opened::Directory {
            path,
            after: None,
            done: false,
        };
        Ok(Handle {
            id,
            handle: self.keep(opened),
        })
    }

    async fn readdir(&mut self, id: u32, handle: String) -> Result<Name, StatusCode> {
        let Some(Opened::Directory { path, after, done }) = self.handles.get(&handle) else {
            return Err(StatusCode::Failure);
        };
        if *done {
            return Err(StatusCode::Eof);
        }

        let operation = FsOperation::List {
            path: path.clone(),
            after: after.clone(),
        };
        let FsReply::Listed { entries, next } = self.call(operation).await.map_err(code)? else {
            return Err(StatusCode::Failure);
        };
        if let Some(Opened::Directory { after, done, .. }) = self.handles.get_mut(&handle) {
            *done = next.is_none();
            *after = next;
        }

        if entries.is_empty() {
            return Err(StatusCode::Eof);
        }

        let files = entries
            .iter()
            .map(|entry| File::new(entry.name.clone(), attributes(entry)))
            .collect();
        Ok(Name { id, files })
    }

    async fn remove(&mut self, id: u32, filename: String) -> Result<Status, StatusCode> {
        Ok(self.remove_kind(id, normalize(&filename), false).await)
    }

    async fn mkdir(
        &mut self,
        id: u32,
        path: String,
        attrs: FileAttributes,
    ) -> Result<Status, StatusCode> {
        let path = normalize(&path);
        let made = self
            .call(FsOperation::Mkdir {
                path: path.clone(),
                parents: false,
            })
            .await;
        if let Err(error) = made {
            return Ok(failed(id, &error));
        }

        let Some(mode) = attrs.permissions else {
            return Ok(ok(id));
        };
        let operation = FsOperation::Set {
            path,
            mode: Some(created(mode)),
            size: None,
            times: None,
        };
        Ok(self.done(id, operation).await)
    }

    async fn rmdir(&mut self, id: u32, path: String) -> Result<Status, StatusCode> {
        Ok(self.remove_kind(id, normalize(&path), true).await)
    }

    // SFTP's own rename leaves a target that exists, as `rename` in sshd's
    // server does; `posix-rename` replaces it.
    async fn rename(&mut self, id: u32, from: String, to: String) -> Result<Status, StatusCode> {
        let to = normalize(&to);
        match self.exists(&to).await {
            Ok(false) => {}
            Ok(true) => {
                return Ok(status(
                    id,
                    StatusCode::Failure,
                    &format!("{to} exists already"),
                ));
            }
            Err(error) => return Ok(failed(id, &error)),
        }

        let operation = FsOperation::Rename {
            from: normalize(&from),
            to,
        };
        Ok(self.done(id, operation).await)
    }

    async fn readlink(&mut self, id: u32, path: String) -> Result<Name, StatusCode> {
        let entry = self.entry(&normalize(&path), false).await.map_err(code)?;
        let target = entry.target.ok_or(StatusCode::Failure)?;
        Ok(Name {
            id,
            files: vec![File::dummy(target)],
        })
    }

    async fn extended(
        &mut self,
        id: u32,
        request: String,
        data: Vec<u8>,
    ) -> Result<Packet, StatusCode> {
        if request != POSIX_RENAME {
            return Err(StatusCode::OpUnsupported);
        }

        let (from, to) = two_strings(&data).ok_or(StatusCode::BadMessage)?;
        let operation = FsOperation::Rename {
            from: normalize(&from),
            to: normalize(&to),
        };
        Ok(self.done(id, operation).await.into())
    }
}

// The path a client names, made absolute against `/` and with its `.` and
// `..` resolved by name, without following symlinks; `..` stops at `/`.
fn normalize(path: &str) -> String {
    let mut parts: Vec<&str> = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            part => parts.push(part),
        }
    }
    format!("/{}", parts.join("/"))
}

// The mode of a file or directory the client makes.
fn created(mode: u32) -> u32 {
    mode & MAX_MODE & !UMASK
}

// The two SSH strings of a `posix-rename` request: each a 32-bit length,
// then its bytes.
fn two_strings(data: &[u8]) -> Option<(String, String)> {
    let string = |bytes: &[u8]| -> Option<(String, usize)> {
        let (length, rest) = bytes.split_first_chunk::<4>()?;
        let length = usize::try_from(u32::from_be_bytes(*length)).ok()?;
        let text = rest.get(..length)?;
        Some((String::from_utf8_lossy(text).into_owned(), 4 + length))
    };
    let (from, used) = string(data)?;
    let (to, _) = string(data.get(used..)?)?;
    Some((from, to))
}

fn attributes(entry: &Entry) -> FileAttributes {
    let kind = match entry.kind {
        Kind::File => TYPE_FILE,
        Kind::Directory => TYPE_DIRECTORY,
        Kind::Symlink => TYPE_SYMLINK,
        Kind::Other => 0,
    };
    let modified = u32::try_from(entry.modified_ms.div_euclid(SECOND_MS.cast_signed())).ok();
    FileAttributes {
        size: Some(entry.size),
        uid: Some(entry.uid),
        user: None,
        gid: Some(entry.gid),
        group: None,
        permissions: Some(kind | entry.mode),
        atime: modified,
        mtime: modified,
    }
}

// The SFTP status of a failed operation, by its category.
fn code(error: Error) -> StatusCode {
    code_of(error.category())
}

fn code_of(category: Category) -> StatusCode {
    match category {
        Category::NotFound => StatusCode::NoSuchFile,
        Category::PermissionDenied => StatusCode::PermissionDenied,
        Category::Unsupported => StatusCode::OpUnsupported,
        _ => StatusCode::Failure,
    }
}

fn status(id: u32, status_code: StatusCode, message: &str) -> Status {
    Status {
        id,
        status_code,
        error_message: message.to_owned(),
        language_tag: "en-US".to_owned(),
    }
}

fn ok(id: u32) -> Status {
    status(id, StatusCode::Ok, "")
}

fn failed(id: u32, error: &Error) -> Status {
    status(id, code_of(error.category()), &error.report().to_string())
}

fn reply(id: u32, result: Result<()>) -> Status {
    match result {
        Ok(()) => ok(id),
        Err(error) => failed(id, &error),
    }
}

#[cfg(test)]
mod tests;
