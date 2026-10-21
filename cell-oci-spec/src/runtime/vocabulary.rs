crate::string_enum! {
    /// OCI runtime IOPriorityClass vocabulary.
    IOPriorityClass {
        IoprioClassRt => "IOPRIO_CLASS_RT",
        IoprioClassBe => "IOPRIO_CLASS_BE",
        IoprioClassIdle => "IOPRIO_CLASS_IDLE",
    }
}
crate::string_enum! {
    /// OCI runtime LinuxNamespaceType vocabulary.
    LinuxNamespaceType {
        Pid => "pid",
        Network => "network",
        Mount => "mount",
        Ipc => "ipc",
        Uts => "uts",
        User => "user",
        Cgroup => "cgroup",
        Time => "time",
    }
}
crate::string_enum! {
    /// OCI runtime LinuxPersonalityDomain vocabulary.
    LinuxPersonalityDomain {
        Linux => "LINUX",
        Linux32 => "LINUX32",
    }
}
crate::string_enum! {
    /// OCI runtime LinuxPersonalityFlag vocabulary.
    LinuxPersonalityFlag {
    }
}
crate::string_enum! {
    /// OCI runtime Arch vocabulary.
    Arch {
        ScmpArchX86 => "SCMP_ARCH_X86",
        ScmpArchX8664 => "SCMP_ARCH_X86_64",
        ScmpArchX32 => "SCMP_ARCH_X32",
        ScmpArchArm => "SCMP_ARCH_ARM",
        ScmpArchAarch64 => "SCMP_ARCH_AARCH64",
        ScmpArchMips => "SCMP_ARCH_MIPS",
        ScmpArchMips64 => "SCMP_ARCH_MIPS64",
        ScmpArchMips64n32 => "SCMP_ARCH_MIPS64N32",
        ScmpArchMipsel => "SCMP_ARCH_MIPSEL",
        ScmpArchMipsel64 => "SCMP_ARCH_MIPSEL64",
        ScmpArchMipsel64n32 => "SCMP_ARCH_MIPSEL64N32",
        ScmpArchPpc => "SCMP_ARCH_PPC",
        ScmpArchPpc64 => "SCMP_ARCH_PPC64",
        ScmpArchPpc64le => "SCMP_ARCH_PPC64LE",
        ScmpArchS390 => "SCMP_ARCH_S390",
        ScmpArchS390x => "SCMP_ARCH_S390X",
        ScmpArchParisc => "SCMP_ARCH_PARISC",
        ScmpArchParisc64 => "SCMP_ARCH_PARISC64",
        ScmpArchRiscv64 => "SCMP_ARCH_RISCV64",
        ScmpArchLoongarch64 => "SCMP_ARCH_LOONGARCH64",
        ScmpArchM68k => "SCMP_ARCH_M68K",
        ScmpArchSh => "SCMP_ARCH_SH",
        ScmpArchSheb => "SCMP_ARCH_SHEB",
    }
}
crate::string_enum! {
    /// OCI runtime LinuxSeccompFlag vocabulary.
    LinuxSeccompFilterFlag {
        SeccompFilterFlagLog => "SECCOMP_FILTER_FLAG_LOG",
        SeccompFilterFlagSpecAllow => "SECCOMP_FILTER_FLAG_SPEC_ALLOW",
        SeccompFilterFlagWaitKillableRecv => "SECCOMP_FILTER_FLAG_WAIT_KILLABLE_RECV",
    }
}
crate::string_enum! {
    /// OCI runtime LinuxSeccompAction vocabulary.
    LinuxSeccompAction {
        ScmpActKill => "SCMP_ACT_KILL",
        ScmpActKillProcess => "SCMP_ACT_KILL_PROCESS",
        ScmpActKillThread => "SCMP_ACT_KILL_THREAD",
        ScmpActTrap => "SCMP_ACT_TRAP",
        ScmpActErrno => "SCMP_ACT_ERRNO",
        ScmpActTrace => "SCMP_ACT_TRACE",
        ScmpActAllow => "SCMP_ACT_ALLOW",
        ScmpActLog => "SCMP_ACT_LOG",
        ScmpActNotify => "SCMP_ACT_NOTIFY",
    }
}
crate::string_enum! {
    /// OCI runtime LinuxSeccompOperator vocabulary.
    LinuxSeccompOperator {
        ScmpCmpNe => "SCMP_CMP_NE",
        ScmpCmpLt => "SCMP_CMP_LT",
        ScmpCmpLe => "SCMP_CMP_LE",
        ScmpCmpEq => "SCMP_CMP_EQ",
        ScmpCmpGe => "SCMP_CMP_GE",
        ScmpCmpGt => "SCMP_CMP_GT",
        ScmpCmpMaskedEq => "SCMP_CMP_MASKED_EQ",
    }
}
crate::string_enum! {
    /// OCI runtime ZOSNamespaceType vocabulary.
    ZOSNamespaceType {
        Pid => "pid",
        Mount => "mount",
        Ipc => "ipc",
        Uts => "uts",
    }
}
crate::string_enum! {
    /// OCI runtime MemoryPolicyModeType vocabulary.
    MemoryPolicyModeType {
        MpolDefault => "MPOL_DEFAULT",
        MpolBind => "MPOL_BIND",
        MpolInterleave => "MPOL_INTERLEAVE",
        MpolWeightedInterleave => "MPOL_WEIGHTED_INTERLEAVE",
        MpolPreferred => "MPOL_PREFERRED",
        MpolPreferredMany => "MPOL_PREFERRED_MANY",
        MpolLocal => "MPOL_LOCAL",
    }
}
crate::string_enum! {
    /// OCI runtime MemoryPolicyFlagType vocabulary.
    MemoryPolicyFlagType {
        MpolFNumaBalancing => "MPOL_F_NUMA_BALANCING",
        MpolFRelativeNodes => "MPOL_F_RELATIVE_NODES",
        MpolFStaticNodes => "MPOL_F_STATIC_NODES",
    }
}
crate::string_enum! {
    /// OCI runtime LinuxSchedulerPolicy vocabulary.
    LinuxSchedulerPolicy {
        SchedOther => "SCHED_OTHER",
        SchedFifo => "SCHED_FIFO",
        SchedRr => "SCHED_RR",
        SchedBatch => "SCHED_BATCH",
        SchedIso => "SCHED_ISO",
        SchedIdle => "SCHED_IDLE",
        SchedDeadline => "SCHED_DEADLINE",
    }
}
crate::string_enum! {
    /// OCI runtime LinuxSchedulerFlag vocabulary.
    LinuxSchedulerFlag {
        SchedFlagResetOnFork => "SCHED_FLAG_RESET_ON_FORK",
        SchedFlagReclaim => "SCHED_FLAG_RECLAIM",
        SchedFlagDlOverrun => "SCHED_FLAG_DL_OVERRUN",
        SchedFlagKeepPolicy => "SCHED_FLAG_KEEP_POLICY",
        SchedFlagKeepParams => "SCHED_FLAG_KEEP_PARAMS",
        SchedFlagUtilClampMin => "SCHED_FLAG_UTIL_CLAMP_MIN",
        SchedFlagUtilClampMax => "SCHED_FLAG_UTIL_CLAMP_MAX",
    }
}
crate::string_enum! {
    /// OCI runtime FreeBSDSharing vocabulary.
    FreeBSDSharing {
        Disable => "disable",
        New => "new",
        Inherit => "inherit",
    }
}
crate::string_enum! {
    /// OCI runtime ContainerState vocabulary.
    ContainerState {
        Creating => "creating",
        Created => "created",
        Running => "running",
        Stopped => "stopped",
    }
}
