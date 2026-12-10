# capsid-edge

[![Latest version](https://img.shields.io/crates/v/capsid-edge.svg)](https://crates.io/crates/capsid-edge)
[![Documentation](https://docs.rs/capsid-edge/badge.svg)](https://docs.rs/capsid-edge)
![License](https://img.shields.io/crates/l/capsid-edge.svg)

The HTTP entrance of Capsid: it takes requests for the routes of every project, checks their API keys, and passes each to a replica with a free slot.
