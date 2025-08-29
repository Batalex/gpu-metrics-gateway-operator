#!/usr/bin/env python3
# Copyright 2025 Canonical
# See LICENSE file for licensing details.
#
# Learn more at: https://juju.is/docs/sdk

"""Charm the service."""

from __future__ import annotations

import json
import logging
from collections import namedtuple
from functools import cached_property

import lightkube
import ops
from charms.grafana_k8s.v0.grafana_dashboard import GrafanaDashboardProvider
from lightkube import Client
from lightkube.models.core_v1 import ServicePort
from lightkube.resources.core_v1 import Service
from ops.model import ActiveStatus

logger = logging.getLogger(__name__)

DEFAULT_PORT = 9400
METRICS_REL = "metrics-endpoint"

DCGMService = namedtuple("DCGMService", ["ip", "port"])


class GpuMetricsGatewayCharm(ops.CharmBase):
    """Charm the service."""

    def __init__(self, *args):
        super().__init__(*args)

        self.framework.observe(self.on.config_changed, self._reconcile)
        self.framework.observe(self.on[METRICS_REL].relation_created, self._reconcile)
        self.framework.observe(self.on[METRICS_REL].relation_changed, self._reconcile)
        self.framework.observe(self.on.collect_unit_status, self._on_collect_status)
        self.framework.observe(self.on.collect_app_status, self._on_collect_status)

        self._service = str(self.config.get("dcgm-exporter-service", ""))
        self._namespace = str(self.config.get("dcgm-exporter-namespace", ""))

        self.grafana_dashboards = GrafanaDashboardProvider(self)

    @cached_property
    def dcgm_service(self) -> DCGMService:
        """NVIDIA DCGM K8s service."""
        client = Client()
        try:
            exporter_service = client.get(Service, name=self._service, namespace=self._namespace)

        except lightkube.ApiError:
            return DCGMService("", DEFAULT_PORT)

        ip = getattr(exporter_service.spec, "clusterIP", "")
        port = DEFAULT_PORT
        ports: list[ServicePort] = getattr(exporter_service.spec, "ports", [])
        for port_spec in ports:
            port = port_spec.port
            break
        return DCGMService(ip, port)

    def _reconcile(
        self, event: ops.ConfigChangedEvent | ops.RelationCreatedEvent | ops.RelationChangedEvent
    ):
        """Set Prometheus scrape configuration for DCGM exporter."""
        if not self.unit.is_leader():
            return

        jobs = [
            {
                "job_name": f"{self.model.name}-{self.app.name}-dcgm-exporter",
                "static_configs": [
                    {"targets": [f"{self.dcgm_service.ip}:{self.dcgm_service.port}"]}
                ],
                "metrics_path": "metrics",
                "scheme": "http",
            }
        ]
        for relation in self.model.relations[METRICS_REL]:
            relation.data[self.app]["scrape_jobs"] = json.dumps(jobs)

    def _on_collect_status(self, event: ops.CollectStatusEvent) -> None:
        """Set the status of the unit/app."""
        if not self._service:
            event.add_status(ops.BlockedStatus("Invalid service name"))

        if not self._namespace:
            event.add_status(ops.BlockedStatus("Invalid namespace"))

        if not self.dcgm_service.ip:
            event.add_status(ops.BlockedStatus("Cannot access DCGM service"))

        event.add_status(ActiveStatus(""))


if __name__ == "__main__":  # pragma: nocover
    ops.main(GpuMetricsGatewayCharm)
