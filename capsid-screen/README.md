# capsid-screen

[![Latest version](https://img.shields.io/crates/v/capsid-screen.svg)](https://crates.io/crates/capsid-screen)
[![Documentation](https://docs.rs/capsid-screen/badge.svg)](https://docs.rs/capsid-screen)
![License](https://img.shields.io/crates/l/capsid-screen.svg)

The screens of Capsid sandboxes: a VNC client for pictures and input, and the page that shows one in a browser.

The page contains [noVNC](https://github.com/novnc/noVNC), under the Mozilla Public License 2.0; `src/viewer.licenses.txt` has its licenses.
`viewer/` generates the page: run `pnpm --filter @capsidjs/screen-viewer generate` after changing it.
