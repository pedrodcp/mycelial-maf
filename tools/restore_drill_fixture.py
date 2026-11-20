"""Own disposable TLS PostgreSQL storage for the isolated recovery drill.

The drill does not authenticate live users or enable normal service authority, so
its database fixture deliberately starts no identity provider. Destruction is
restricted to the uniquely named PostgreSQL container created by this instance
and its inspected anonymous data volume; independent custody is never mounted.
"""

from __future__ import annotations

import json
import re
import subprocess

from tools.service_fixture import ServiceFixture


class RestoreDrillDatabase(ServiceFixture):
    """Keep genuine PostgreSQL/TLS/provisioning while omitting unused IdP startup."""

    def start_issuer(self) -> None:
        """Leave live identity unavailable; quarantine must not infer its authority."""

    def destroy_database_volume(self) -> None:
        """Destroy only this instance's verified anonymous PostgreSQL data storage."""
        if hasattr(self, "_disk_stop"):
            self._disk_stop.set()
            self._disk_thread.join(timeout=10)
            if self._disk_thread.is_alive():
                raise RuntimeError("restore_drill_monitor_did_not_stop")
        if len(self.containers) != 1:
            raise RuntimeError("restore_drill_unexpected_container_set")
        container = self.containers[0]
        if re.fullmatch(r"mycelial-identity-pg-[0-9a-f]{32}", container) is None:
            raise RuntimeError("restore_drill_container_not_owned")
        mounts = json.loads(self.docker("inspect", "--format", "{{json .Mounts}}", container))
        data_mounts = [
            mount for mount in mounts if mount["Destination"] == "/var/lib/postgresql/data"
        ]
        if len(data_mounts) != 1:
            raise RuntimeError("restore_drill_data_mount_invalid")
        mount = data_mounts[0]
        volume = mount.get("Name", "")
        if mount["Type"] != "volume" or re.fullmatch(r"[0-9a-f]{64}", volume) is None:
            raise RuntimeError("restore_drill_requires_anonymous_volume")
        self.docker("rm", "--force", "--volumes", container, timeout=30)
        self.containers.remove(container)
        for arguments in (("inspect", container), ("volume", "inspect", volume)):
            result = subprocess.run(
                [self.engine, *arguments], capture_output=True, check=False, timeout=15
            )
            if result.returncode == 0:
                raise RuntimeError("restore_drill_storage_survived_loss")
        # Failed inspect alone might indicate a failed engine. A successful
        # inventory query proves the daemon remains available after destruction.
        containers = self.docker("ps", "--all", "--format", "{{.Names}}")
        volumes = self.docker("volume", "ls", "--format", "{{.Name}}")
        if container in containers.splitlines() or volume in volumes.splitlines():
            raise RuntimeError("restore_drill_storage_survived_loss")
        self._database_volume_destroyed = True
