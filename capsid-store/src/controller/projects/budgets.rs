use capsid_database::{Result, records};
use capsid_model::{
    ProjectId,
    event::{Detail, Kind as EventKind},
    project::{Overrun, Project, Transition},
    time::UnixMillis,
};
use rusqlite::params;

use crate::controller::{
    ControllerStore, events, metering,
    projects::{parents_open, quota, terms},
};

// The shares of a budget, in percent, at which its project gets an event.
const MARKS: [u8; 3] = [50, 80, 100];

const MARK_BY_BUDGET: &str = "
    SELECT percent FROM budget_marks WHERE project = ?1 AND budget = ?2 AND period = ?3";

const PUT_MARK: &str = "
    INSERT INTO budget_marks (project, budget, period, percent) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(project, budget)
    DO UPDATE SET period = excluded.period, percent = excluded.percent";

// Something that a project's budgets did.
struct Notice {
    project: ProjectId,

    name: String,

    state: String,

    reason: Option<String>,
}

impl Notice {
    fn new(project: &Project, state: impl Into<String>, reason: Option<String>) -> Self {
        Self {
            project: project.id,
            name: project.path.clone(),
            state: state.into(),
            reason,
        }
    }
}

impl events::Evented for Notice {
    const KIND: EventKind = EventKind::Budget;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.project.to_string()
    }

    fn name(&self) -> Option<String> {
        Some(self.name.clone())
    }

    fn state(&self) -> String {
        self.state.clone()
    }

    fn details(_before: Option<&Self>, after: &Self) -> Vec<Detail> {
        after
            .reason
            .iter()
            .map(|reason| Detail::Reason {
                reason: reason.clone(),
            })
            .collect()
    }
}

// What the budgets changed as of the last usage sample.
#[derive(Debug, Default)]
pub struct Enforced {
    pub suspended: Vec<Transition>,

    // Projects that a budget suspended and that have room in it again, because
    // its period ended or the budget changed.
    pub restored: Vec<ProjectId>,
}

impl ControllerStore {
    // Suspends each project past a budget of its own that stops it, which
    // suspends its subtree too, and names those that can go on.
    pub fn enforce_budgets(&mut self, now: UnixMillis) -> Result<Enforced> {
        let mut enforced = Enforced::default();
        for project in self.list_projects()? {
            if project.removal.is_some() {
                continue;
            }

            self.mark_budgets(&project, now)?;
            let by_budget = project
                .suspension
                .as_ref()
                .map(|suspension| suspension.until.is_some());
            if by_budget == Some(false) {
                continue;
            }

            let terms = terms(&self.connection, project.id)?;
            let own = terms.levels.len() - 1;
            let spent = quota::spent(&self.connection, &terms, Overrun::Stop, |level, _| {
                level == own
            })?;
            match (by_budget, spent) {
                (None, Some(spent)) => {
                    let reason = spent.reason.clone();
                    let transition = self.suspend_project(project.id, now, Some(spent))?;
                    enforced.suspended.push(transition);
                    self.notice(&Notice::new(&project, "suspended", Some(reason)), now)?;
                }
                // What it stopped could not start below a suspended project.
                (Some(true), None) if parents_open(&self.connection, project.id)? => {
                    enforced.restored.push(project.id);
                    self.notice(&Notice::new(&project, "resumed", None), now)?;
                }
                _ => {}
            }
        }
        Ok(enforced)
    }

    fn notice(&mut self, notice: &Notice, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        events::record(&tx, None, notice, now)?;
        tx.commit()
    }

    // Records which marks the project's own budgets passed in this period.
    fn mark_budgets(&mut self, project: &Project, now: UnixMillis) -> Result<()> {
        let Some(sampled_at) = metering::sampled_at(&self.connection)? else {
            return Ok(());
        };
        let terms = terms(&self.connection, project.id)?;
        let own = terms.levels.len() - 1;
        for (level, _, budget) in terms.budgets() {
            if level != own {
                continue;
            }

            let from = budget.period.start(sampled_at);
            let used = metering::percent_used(&self.connection, project.id, budget, from)?;
            let Some(mark) = MARKS
                .into_iter()
                .rev()
                .find(|mark| used >= u128::from(*mark))
            else {
                continue;
            };
            let name = budget.to_string();
            let marked: Option<u8> = records::value(
                &self.connection,
                MARK_BY_BUDGET,
                params![project.id, name, from],
            )?;
            if marked.is_some_and(|marked| marked >= mark) {
                continue;
            }

            let tx = self.connection.write()?;
            records::execute(&tx, PUT_MARK, params![project.id, name, from, mark])?;
            let reason = format!("{used}% of {name} is used");
            let notice = Notice::new(project, format!("{mark}%"), Some(reason));
            events::record(&tx, None, &notice, now)?;
            tx.commit()?;
        }
        Ok(())
    }
}
