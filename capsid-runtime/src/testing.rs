pub use capsid_model::testing::{image_id, instance_spec, valid_name};

use crate::{
    Drivers,
    firecracker::{Firecracker, Guest, GuestBundle},
};

// Drivers that are never executed.
pub fn drivers() -> Drivers {
    Drivers {
        executable: "/unused/capsid".into(),
        guest_assets: None,
        systemd: None,
        firecracker: Some(Firecracker {
            firecracker: "/unused/firecracker".into(),
            jailer: None,
            guest: Guest::new(GuestBundle {
                kernel: image_id('1'),
                runtime: image_id('2'),
            }),
        }),
        gvisor: None,
        docker: None,
        host: None,
    }
}
