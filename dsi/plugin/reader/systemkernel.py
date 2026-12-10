import subprocess

from dsi.plugin.reader import Environment


class SystemKernel(Environment):
    """
    Plugin for reading environment provenance data.

    An environment provenance plugin which does the following:

    1. System Kernel Version

    2. Kernel compile-time config

    3. Kernel boot config

    4. Kernel runtime config

    5. Kernel modules and module config
    
    6. Container information, if containerized
    """

    def __init__(self, **kwargs) -> None:
        """Initialize SystemKernel with initial provenance info."""
        super().__init__()

    def add_rows(self) -> None:
        # Kernel version is obtained by the "uname -r" command
        self.posix_info["kernel_version"] = [self.get_cmd_output(["uname -r"])]

        self.posix_info["kernel_compile_time_config"] = [self.get_kernel_ct_config()]

        # Kernel boot-time configuration is collected by looking at /proc/cmdline.
        self.posix_info["kernel_boot_time_config"] = [self.get_cmd_output(["cat /proc/cmdline"])]

        self.posix_info["kernel_run_time_config"] = [self.get_kernel_rt_config()]
        self.posix_info["kernel_module_config"] = [self.get_kernel_mod_config()]

        self.set_schema(self.posix_info)

    def get_kernel_ct_config(self) -> dict:
        """
        Kernel compile-time configuration is collected by looking at /boot/config-(kernel version)
        and removing comments and empty lines.

        The output of said command is newline-delimited option=value pairs.
        """
        command = ["cat /boot/config-$(uname -r) | sed -e '/#/d' -e '/^$/d'"]
        res = self.get_cmd_output(command)
        lines = res.split("\n")
        ct_config = {}
        for line in lines:  # each line is an option=value pair
            option, value = line.split("=", maxsplit=1)
            ct_config[option] = value
        return ct_config

    def get_kernel_rt_config(self) -> dict:
        """
        Kernel run-time configuration is collected with the "sysctl -a" command.

        The output of this command is lines consisting of two possibilities:
        option = value (note the spaces), and sysctl: permission denied ...
        The option = value pairs are added to the output dict.
        """
        command = ["sysctl -a 2>&1"]
        res = self.get_cmd_output(command)
        lines = res.split("\n")
        rt_config = {}
        for line in lines:
            if "=" in line:  # if the line is not permission denied
                option, value = line.split(
                    " = ", maxsplit=1)  # note the spaces
                rt_config[option] = value
            # If line is permission denied, ignore it.
        return rt_config

    def get_kernel_mod_config(self) -> dict:
        """
        Kernel module configuration is collected with the "lsmod" and "modinfo" commands.

        Each module and modinfo are stored as a key-value pair in the returned dict.
        """
        lsmod_command = ["lsmod | tail -n +2 | awk '{print $1}'"]
        modules = self.get_cmd_output(lsmod_command).split("\n")

        sep = "END MODINFO"
        modinfo_command = ["/sbin/modinfo $(lsmod | tail -n +2 | awk '{print $1}' | \
                           sed 's/nvidia_/nvidia-current-/g' | \
                           sed 's/^nvidia$/nvidia-current/g') | ",
                           f"sed -e 's/filename:/{sep}filename:/g'"]
        modinfos = self.get_cmd_output(
            modinfo_command, ignore_stderr=True).split("\n" + sep)

        mod_configs = {}
        for mod, info in zip(modules, modinfos):
            mod_configs["/sbin/modinfo " + mod] = info
        return mod_configs

    @staticmethod
    def get_cmd_output(cmd: list, ignore_stderr=False) -> str:
        """
        Runs a given command and returns the stdout if successful.

        If stderr is not empty, an exception is raised with the stderr text.
        """
        proc = subprocess.run(cmd, capture_output=True, shell=True)
        if proc.stderr != b"" and not ignore_stderr:
            raise Exception(proc.stderr)
        return proc.stdout.strip().decode("utf-8")
