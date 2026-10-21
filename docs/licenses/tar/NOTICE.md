# Tar attribution

Cell uses the published `tar` crate under its Apache-2.0 or MIT license.
Its source is maintained at <https://github.com/composefs/tar-rs>.

Cell's internal archive reader follows tar-rs 0.4.46's checksum calculation,
GNU name precedence, and handling of extension sequences. These license copies
retain attribution for that implementation reference. The reader and its tests
are maintained in `cell-image`; Cell does not vendor or patch the tar crate.
