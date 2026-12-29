use std::{
    collections::BTreeSet,
    io::{self, IsTerminal as _},
    process::ExitCode,
    time::Duration,
};

use capsid_error::Result;
use capsid_model::{
    IdempotentRequest, InstanceId, RequestId, Selector,
    api::route,
    job::{
        State as JobState,
        group::{Inspection, Member, Progress},
    },
};
use tokio::{
    signal::unix::{SignalKind, signal},
    task, time,
};

use crate::{
    batch::{Batch, items::Job},
    exit::INTERRUPTED,
};

// How often a fanned-out run looks at its group.
pub(crate) const POLL_INTERVAL: Duration = Duration::from_secs(2);

impl Batch<'_> {
    // Follows a group until every job ended, downloading each job's output as
    // it finishes. Ctrl-C asks whether to cancel the group or leave it running.
    // `jobs` is empty for a group that an earlier command started.
    pub(crate) async fn follow(&self, group: &Selector, jobs: &[Job]) -> Result<ExitCode> {
        let mut downloader = self.downloader();
        let mut interrupts = signal(SignalKind::interrupt())?;
        let mut previous = String::new();
        loop {
            let inspection: Inspection = self.client.get(&route::job_group(group)).await?;
            let status = status(&inspection);
            if status != previous {
                self.output
                    .progress(format_args!("{}: {status}", inspection.group.spec.name));
                previous = status;
            }

            if let Some(downloader) = &mut downloader {
                downloader
                    .take_written(&instances(&inspection, |_| true))
                    .await?;
            }

            if inspection.progress != Progress::Pending {
                let failed: Vec<&Member> = inspection
                    .members
                    .iter()
                    .filter(|member| failed(member))
                    .collect();
                for member in &failed {
                    self.report_failure(group, member, jobs);
                }

                // A job that ended since the last look may not have published
                // its output yet.
                if let Some(downloader) = downloader {
                    let code = downloader
                        .finish(&instances(&inspection, succeeded), self.output)
                        .await?;
                    if code != ExitCode::SUCCESS {
                        return Ok(code);
                    }
                }

                if inspection.progress != Progress::Succeeded || !failed.is_empty() {
                    self.output.progress(format_args!(
                        "`capsid job-group rm {group}` removes the jobs with their logs"
                    ));
                    return Ok(ExitCode::FAILURE);
                }

                self.remove(group).await?;
                return Ok(ExitCode::SUCCESS);
            }

            tokio::select! {
                () = time::sleep(POLL_INTERVAL) => {}
                _ = interrupts.recv() => {
                    if self.cancel(group).await? {
                        self.output.progress(format_args!("cancelling {group}"));
                    } else {
                        self.output.progress(format_args!(
                            "{group} keeps running; `{} --attach {group}` follows it again",
                            self.command
                        ));
                        return Ok(ExitCode::from(INTERRUPTED));
                    }
                }
            }
        }
    }

    // Asks on the terminal whether to cancel the group; without a terminal the
    // group keeps running.
    async fn cancel(&self, group: &Selector) -> Result<bool> {
        if !io::stdin().is_terminal() {
            return Ok(false);
        }

        eprint!("cancel {group}? [y/N] ");
        let answer = task::spawn_blocking(|| {
            let mut line = String::new();
            io::stdin().read_line(&mut line).map(|_| line)
        })
        .await??;
        if !answer.trim().eq_ignore_ascii_case("y") {
            return Ok(false);
        }

        let request = IdempotentRequest {
            request_id: RequestId::new(),
        };
        let _: Inspection = self
            .client
            .post(&route::job_group_cancel(group), &request)
            .await?;
        Ok(true)
    }

    // Like a single run, whose sandbox is removed when it ends.
    async fn remove(&self, group: &Selector) -> Result<()> {
        let request = IdempotentRequest {
            request_id: RequestId::new(),
        };
        let _: Inspection = self
            .client
            .post(&route::job_group_remove(group), &request)
            .await?;
        Ok(())
    }

    // Names the items too, so that they can be run again.
    fn report_failure(&self, group: &Selector, member: &Member, jobs: &[Job]) {
        match member.instance {
            Some(instance) => self.output.progress(format_args!(
                "{} failed: capsid logs {instance}",
                member.name
            )),
            None => self
                .output
                .progress(format_args!("{} failed before it started", member.name)),
        }

        let job = jobs
            .iter()
            .find(|job| member.name.as_str() == job.name(group));
        if let Some(job) = job.filter(|job| !job.items.is_empty()) {
            self.output
                .progress(format_args!("  it had {}", job.items.join(", ")));
        }
    }
}

fn instances(inspection: &Inspection, wanted: impl Fn(&Member) -> bool) -> BTreeSet<InstanceId> {
    inspection
        .members
        .iter()
        .filter(|member| wanted(member))
        .filter_map(|member| member.instance)
        .collect()
}

fn failed(member: &Member) -> bool {
    matches!(&member.run.state, JobState::Finished { result } if result.failed())
}

fn succeeded(member: &Member) -> bool {
    matches!(&member.run.state, JobState::Finished { result } if !result.failed())
}

fn status(inspection: &Inspection) -> String {
    let mut queued = 0;
    let mut running = 0;
    let mut done = 0;
    let mut failures = 0;
    for member in &inspection.members {
        match &member.run.state {
            _ if failed(member) => failures += 1,
            JobState::Finished { .. } => done += 1,
            JobState::Pending => queued += 1,
            _ => running += 1,
        }
    }
    format!("{queued} queued, {running} running, {done} done, {failures} failed")
}
