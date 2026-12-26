mod viewer;
mod viewing;
mod vnc;

pub use viewer::{Input, Socket, asks_for_socket, bridge, page, refuse, switch};
pub use vnc::{Button, Frame, MAX_HEIGHT, MAX_WIDTH, Screen};
