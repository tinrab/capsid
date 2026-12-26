use std::{future, sync::Arc, time::Duration};

use capsid_identity::workload::verify_link;
use capsid_model::{
    InstanceId,
    edge::{
        Table, TableRoute,
        links::{LINK_PARAMETER, LinkClaims, LinkKind},
    },
    time::UnixMillis,
};
use hyper::Uri;
use tokio::{sync::watch, time};

use crate::upstream::Upstream;

// The link that a request to a screen came with.
pub(crate) fn find(uri: &Uri) -> Option<&str> {
    uri.query()?
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .find(|(name, _)| *name == LINK_PARAMETER)
        .map(|(_, link)| link)
}

// What lets a request in at a screen: a link, or a key or a pass, which open
// every screen of the project.
#[derive(Clone)]
pub(crate) struct Grant {
    link: Option<LinkClaims>,

    table: watch::Receiver<Arc<Table>>,
}

impl Grant {
    pub(crate) fn by_caller(upstream: &dyn Upstream) -> Self {
        Self {
            link: None,
            table: upstream.table(),
        }
    }

    pub(crate) fn by_link(
        upstream: &dyn Upstream,
        route: &TableRoute,
        link: &str,
        now: UnixMillis,
    ) -> Option<Self> {
        let table = upstream.table();
        let claims = verify_link(link, &table.borrow().identity, now).ok()?;
        let opens = claims.project == route.project
            && claims.aud == route.host
            && !table.borrow().withdrawn_links.contains(&claims.jti);
        opens.then_some(Self {
            link: Some(claims),
            table,
        })
    }

    // The only sandbox it opens, if it doesn't open them all.
    pub(crate) fn instance(&self) -> Option<InstanceId> {
        self.link.as_ref().map(|link| link.instance)
    }

    pub(crate) fn opens_devtools(&self) -> bool {
        self.link
            .as_ref()
            .is_none_or(|link| link.kind == LinkKind::Devtools)
    }

    pub(crate) fn opens_page(&self) -> bool {
        self.link
            .as_ref()
            .is_none_or(|link| link.kind != LinkKind::Devtools)
    }

    pub(crate) fn only_views(&self) -> bool {
        self.link
            .as_ref()
            .is_some_and(|link| link.kind == LinkKind::View)
    }

    // The origins whose pages may show the screen in a frame.
    pub(crate) fn embedders(&self) -> impl Iterator<Item = &str> {
        self.link
            .iter()
            .flat_map(|link| link.embed.iter().map(String::as_str))
    }

    // Returns when the link's time is up, or it was withdrawn.
    pub(crate) async fn ended(mut self) {
        let Some(link) = self.link else {
            return future::pending().await;
        };
        let left = link.exp.saturating_sub(UnixMillis::now().as_secs());
        tokio::select! {
            () = time::sleep(Duration::from_secs(left)) => {}
            _ = self.table.wait_for(|table| table.withdrawn_links.contains(&link.jti)) => {}
        }
    }
}
