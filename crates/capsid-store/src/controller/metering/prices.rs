use capsid_database::{Result, StoreError, records};
use capsid_model::{
    ProjectId,
    price::{Level, List, MAX_PRICES, Money, Price, SetRequest},
    time::UnixMillis,
    usage::{RETENTION_MS, hour_of},
};
use rusqlite::{Connection, params};

use super::sampled_at;
use crate::controller::{ControllerStore, projects};

const LIST_PRICES: &str = "
    SELECT item, from_hour, price FROM prices WHERE project = ?1 ORDER BY item, from_hour";

const PUT_PRICE: &str = "
    INSERT INTO prices (project, item, from_hour, price) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(project, item, from_hour) DO UPDATE SET price = excluded.price";

const COUNT_PRICES: &str = "SELECT COUNT(*) FROM prices WHERE project = ?1";

// A price that another one replaced before the oldest bucket prices nothing.
const DELETE_REPLACED_PRICES: &str = "
    DELETE FROM prices WHERE project = ?1 AND EXISTS (SELECT 1 FROM prices AS later
        WHERE later.project = prices.project AND later.item = prices.item
            AND later.from_hour > prices.from_hour AND later.from_hour <= ?2)";

fn level(connection: &Connection, project: Option<ProjectId>) -> Result<Level> {
    let rows = records::rows(
        connection,
        LIST_PRICES,
        [projects::owner_column(project)],
        |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, UnixMillis>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        },
    )?;
    let prices = rows
        .into_iter()
        .map(|(item, from, price)| {
            Ok(Price {
                item: item.parse()?,
                from,
                price: price.map(|price| price.parse::<Money>()).transpose()?,
            })
        })
        .collect::<Result<_>>()?;
    Ok(Level { project, prices })
}

// The prices that apply to a project, its own first, or only the cluster's.
fn levels(connection: &Connection, project: Option<ProjectId>) -> Result<Vec<Level>> {
    let path = match project {
        Some(project) => projects::path_ids(connection, project)?,
        None => Vec::new(),
    };
    path.into_iter()
        .rev()
        .map(Some)
        .chain([None])
        .map(|project| level(connection, project))
        .collect()
}

pub(crate) fn list(connection: &Connection, project: Option<ProjectId>) -> Result<List> {
    Ok(List::new(levels(connection, project)?))
}

impl ControllerStore {
    // Sets what a project pays, or what every project without prices of its own
    // does. An hour that is closed keeps its prices.
    pub fn set_prices(
        &mut self,
        project: Option<ProjectId>,
        request: &SetRequest,
        now: UnixMillis,
    ) -> Result<Level> {
        let tx = self.connection.write()?;
        let open = hour_of(sampled_at(&tx)?.unwrap_or(now).max(now));
        let from = request.from.map_or(open, hour_of);
        if from < open {
            return Err(StoreError::invalid(
                "prices can change from the current hour on, not for hours that are over",
            ));
        }

        let owner = projects::owner_column(project);
        for change in &request.prices {
            records::execute(
                &tx,
                PUT_PRICE,
                params![
                    owner,
                    change.item.to_string(),
                    from,
                    change.price.map(|price| price.to_string())
                ],
            )?;
        }

        records::execute(
            &tx,
            DELETE_REPLACED_PRICES,
            params![owner, hour_of(now.before(RETENTION_MS))],
        )?;
        if records::count(&tx, COUNT_PRICES, [&owner])? > MAX_PRICES {
            return Err(StoreError::quota_exceeded(format!(
                "a project has at most {MAX_PRICES} prices, the replaced ones of the last 35 days included"
            )));
        }

        let level = level(&tx, project)?;
        tx.commit()?;
        Ok(level)
    }

    // The prices that apply to a project, its own first. A level above the
    // caller's own project has no name.
    pub fn list_prices(&self, project: Option<ProjectId>) -> Result<Vec<Level>> {
        let tx = self.connection.snapshot()?;
        let mut levels = levels(&tx, project)?;
        levels.retain(|level| !level.prices.is_empty());
        if let Some(home) = self.home {
            for level in &mut levels {
                if let Some(project) = level.project
                    && !projects::within(&tx, project, home)?
                {
                    level.project = None;
                }
            }
        }
        Ok(levels)
    }
}
