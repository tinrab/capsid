use std::time::Duration;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use capsid_client::{Attachment, Client};
use capsid_error::{Error, Result};
use capsid_host::with_deadline;
use capsid_model::InstanceId;
use capsid_screen::{Button, Screen};
use rmcp::model::ContentBlock;
use serde::Serialize;
use tokio::{sync::Semaphore, time};

use crate::{
    instance::screen,
    mcp::input::{Action, Direction},
};

// Claude's models scale a larger picture down before they look at it, and then
// point at places in the smaller one, so a larger screen is scaled here. See
// https://platform.claude.com/docs/en/build-with-claude/vision-coordinates.
const MAX_EDGE: u32 = 1568;

const MAX_PATCHES: u32 = 1568;

const PATCH_EDGE: u32 = 28;

// A program needs a moment between two events: Chromium loses a key that
// comes with the click that focuses its field.
const EVENT_DELAY: Duration = Duration::from_millis(100);

// What the program draws in answer to the last event.
const SETTLE_DELAY: Duration = Duration::from_millis(500);

// The sandbox may stop reading what it is sent.
const ACT_TIMEOUT: Duration = Duration::from_secs(60);

const MAX_ACTIONS: usize = 32;

const MAX_CLICKS: u8 = 3;

const MAX_STEPS: u8 = 50;

// A picture for the model, in whose pixels the model says where to act.
#[derive(Serialize)]
pub(crate) struct Shot {
    width: u16,

    height: u16,

    #[serde(skip)]
    png: Vec<u8>,
}

impl Shot {
    pub(crate) fn block(&self) -> ContentBlock {
        ContentBlock::image(STANDARD.encode(&self.png), "image/png")
    }
}

pub(crate) async fn shoot(
    client: &Client,
    sandbox: InstanceId,
    pictures: &Semaphore,
) -> Result<Shot> {
    picture(&mut screen::open(client, sandbox).await?, pictures).await
}

pub(crate) async fn act(
    client: &Client,
    sandbox: InstanceId,
    actions: &[Action],
    pictures: &Semaphore,
) -> Result<Shot> {
    if actions.len() > MAX_ACTIONS {
        return Err(Error::invalid(format!(
            "one call takes at most {MAX_ACTIONS} actions"
        )));
    }

    let mut screen = screen::open(client, sandbox).await?;
    with_deadline(ACT_TIMEOUT, "the screen to take the actions", async {
        for action in actions {
            perform(&mut screen, action).await?;
            time::sleep(EVENT_DELAY).await;
        }
        Ok::<_, Error>(())
    })
    .await??;
    time::sleep(SETTLE_DELAY).await;
    picture(&mut screen, pictures).await
}

async fn perform(screen: &mut Screen<Attachment>, action: &Action) -> Result<()> {
    match action {
        Action::Click {
            x,
            y,
            button,
            count,
        } => {
            let (x, y) = on_screen(screen.size(), *x, *y)?;
            for _ in 0..count.unwrap_or(1).clamp(1, MAX_CLICKS) {
                screen.click(x, y, (*button).into()).await?;
            }
        }
        Action::Move { x, y } => {
            let (x, y) = on_screen(screen.size(), *x, *y)?;
            screen.point(x, y, None).await?;
        }
        Action::Type { text } => screen.write(text).await?,
        Action::Press { keys } => screen.press(keys).await?,
        Action::Scroll {
            x,
            y,
            direction,
            steps,
        } => {
            let (x, y) = on_screen(screen.size(), *x, *y)?;
            let wheel = match direction {
                Direction::Up => Button::WheelUp,
                Direction::Down => Button::WheelDown,
                Direction::Left => Button::WheelLeft,
                Direction::Right => Button::WheelRight,
            };
            for _ in 0..steps.unwrap_or(3).clamp(1, MAX_STEPS) {
                screen.click(x, y, wheel).await?;
            }
        }
    }
    Ok(())
}

async fn picture(screen: &mut Screen<Attachment>, pictures: &Semaphore) -> Result<Shot> {
    let _permit = pictures
        .acquire()
        .await
        .map_err(|error| Error::internal("no more pictures are taken").with_source(error))?;
    let (width, height) = shown_size(screen.size())?;
    let png = screen.picture().await?.scaled(width, height).png()?;
    Ok(Shot { width, height, png })
}

// The largest size in the screen's proportions that a model sees unscaled.
fn shown_size((width, height): (u16, u16)) -> Result<(u16, u16)> {
    let scaled = |shown: u16| {
        let height = u32::from(height) * u32::from(shown) / u32::from(width);
        height.max(1)
    };
    let fits = |shown: u16| {
        let (shown, height) = (u32::from(shown), scaled(shown));
        shown.max(height) <= MAX_EDGE
            && shown.div_ceil(PATCH_EDGE) * height.div_ceil(PATCH_EDGE) <= MAX_PATCHES
    };
    let shown = (1..=width).rev().find(|&shown| fits(shown)).unwrap_or(1);
    Ok((shown, u16::try_from(scaled(shown))?))
}

// The pixel of the screen in the middle of what a pixel of the picture shows.
fn on_screen(screen: (u16, u16), x: u16, y: u16) -> Result<(u16, u16)> {
    let (width, height) = shown_size(screen)?;
    if x >= width || y >= height {
        return Err(Error::invalid(format!(
            "{x},{y} is outside the picture, which has {width}x{height} pixels"
        )));
    }

    let middle = |at: u16, screen: u16, shown: u16| {
        let twice = (2 * u32::from(at) + 1) * u32::from(screen) / u32::from(shown);
        u16::try_from(twice / 2)
    };
    Ok((middle(x, screen.0, width)?, middle(y, screen.1, height)?))
}

#[cfg(test)]
mod tests {
    use capsid_core::testing;

    use super::*;

    #[test]
    fn test_a_click_on_a_scaled_picture_lands_where_it_points() -> testing::Result {
        assert_eq!(shown_size((1280, 800))?, (1280, 800));
        assert_eq!(on_screen((1280, 800), 1279, 799)?, (1279, 799));
        assert_eq!(shown_size((1920, 1080))?, (1456, 819));
        assert_eq!(on_screen((1920, 1080), 728, 409)?, (960, 540));
        assert!(on_screen((1920, 1080), 1500, 10).is_err());
        Ok(())
    }
}
