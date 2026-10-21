//! Retained convenience vocabularies from oci-spec-rs; see PROVENANCE.md.
crate::string_enum! {
    /// Linux capability wire names.
    Capability {
        AuditControl => "CAP_AUDIT_CONTROL",
        AuditRead => "CAP_AUDIT_READ",
        AuditWrite => "CAP_AUDIT_WRITE",
        BlockSuspend => "CAP_BLOCK_SUSPEND",
        Bpf => "CAP_BPF",
        CheckpointRestore => "CAP_CHECKPOINT_RESTORE",
        Chown => "CAP_CHOWN",
        DacOverride => "CAP_DAC_OVERRIDE",
        DacReadSearch => "CAP_DAC_READ_SEARCH",
        Fowner => "CAP_FOWNER",
        Fsetid => "CAP_FSETID",
        IpcLock => "CAP_IPC_LOCK",
        IpcOwner => "CAP_IPC_OWNER",
        Kill => "CAP_KILL",
        Lease => "CAP_LEASE",
        LinuxImmutable => "CAP_LINUX_IMMUTABLE",
        MacAdmin => "CAP_MAC_ADMIN",
        MacOverride => "CAP_MAC_OVERRIDE",
        Mknod => "CAP_MKNOD",
        NetAdmin => "CAP_NET_ADMIN",
        NetBindService => "CAP_NET_BIND_SERVICE",
        NetBroadcast => "CAP_NET_BROADCAST",
        NetRaw => "CAP_NET_RAW",
        Perfmon => "CAP_PERFMON",
        Setgid => "CAP_SETGID",
        Setfcap => "CAP_SETFCAP",
        Setpcap => "CAP_SETPCAP",
        Setuid => "CAP_SETUID",
        SysAdmin => "CAP_SYS_ADMIN",
        SysBoot => "CAP_SYS_BOOT",
        SysChroot => "CAP_SYS_CHROOT",
        SysModule => "CAP_SYS_MODULE",
        SysNice => "CAP_SYS_NICE",
        SysPacct => "CAP_SYS_PACCT",
        SysPtrace => "CAP_SYS_PTRACE",
        SysRawio => "CAP_SYS_RAWIO",
        SysResource => "CAP_SYS_RESOURCE",
        SysTime => "CAP_SYS_TIME",
        SysTtyConfig => "CAP_SYS_TTY_CONFIG",
        Syslog => "CAP_SYSLOG",
        WakeAlarm => "CAP_WAKE_ALARM",
    }
}
crate::string_enum! {
    /// POSIX resource limit names.
    PosixRlimitType {
        RlimitCpu => "RLIMIT_CPU",
        RlimitFsize => "RLIMIT_FSIZE",
        RlimitData => "RLIMIT_DATA",
        RlimitStack => "RLIMIT_STACK",
        RlimitCore => "RLIMIT_CORE",
        RlimitRss => "RLIMIT_RSS",
        RlimitNproc => "RLIMIT_NPROC",
        RlimitNofile => "RLIMIT_NOFILE",
        RlimitMemlock => "RLIMIT_MEMLOCK",
        RlimitAs => "RLIMIT_AS",
        RlimitLocks => "RLIMIT_LOCKS",
        RlimitSigpending => "RLIMIT_SIGPENDING",
        RlimitMsgqueue => "RLIMIT_MSGQUEUE",
        RlimitNice => "RLIMIT_NICE",
        RlimitRtprio => "RLIMIT_RTPRIO",
        RlimitRttime => "RLIMIT_RTTIME",
    }
}
crate::string_enum! {
    /// Linux device kind.
    LinuxDeviceType { A => "a", B => "b", C => "c", U => "u", P => "p", }
}
/// Ordered capability values. Runtime support is a caller responsibility.
pub type Capabilities = Vec<Capability>;
