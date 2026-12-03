
use chrono::Utc;
use common::Event;
use std::collections::BTreeMap;
use sysinfo::{Disks, Networks, System};

pub struct MetricsCollector {
    system: System,
    disks: Disks,
    networks: Networks,
}

impl MetricsCollector {
    pub fn new() -> Self {
        let mut system = System::new();

        system.refresh_cpu_usage();
        system.refresh_memory();

        Self {
            system,
            disks: Disks::new_with_refreshed_list(),
            networks: Networks::new_with_refreshed_list(),
        }
    }

    pub fn collect(&mut self) -> Vec<Event> {
        self.system.refresh_cpu_usage();
        self.system.refresh_memory();
        self.disks.refresh(true);
        self.networks.refresh(true);

        let timestamp = Utc::now().to_rfc3339();

        let mut events = Vec::new();

        // CPU usage
        events.push(Self::metric(
            "cpu_usage_percent",
            self.system.global_cpu_usage() as f64,
            &timestamp,
            BTreeMap::new(),
        ));

        // Memory used
        events.push(Self::metric(
            "memory_used_bytes",
            self.system.used_memory() as f64,
            &timestamp,
            BTreeMap::new(),
        ));

        // Total memory
        events.push(Self::metric(
            "memory_total_bytes",
            self.system.total_memory() as f64,
            &timestamp,
            BTreeMap::new(),
        ));

        // Disk metrics per mount
        for disk in &self.disks {
            let mut dimensions = BTreeMap::new();

            dimensions.insert(
                "mount".to_owned(),
                disk.mount_point()
                    .to_string_lossy()
                    .into_owned(),
            );

            let total = disk.total_space();
            let available = disk.available_space();

            let used = total.saturating_sub(available);

            events.push(Self::metric(
                "disk_used_bytes",
                used as f64,
                &timestamp,
                dimensions.clone(),
            ));

            events.push(Self::metric(
                "disk_total_bytes",
                total as f64,
                &timestamp,
                dimensions,
            ));
        }

        // Network metrics per interface
        for (name, network) in &self.networks {
            let mut dimensions = BTreeMap::new();

            dimensions.insert(
                "interface".to_owned(),
                name.to_string(),
            );

            events.push(Self::metric(
                "network_sent_bytes",
                network.total_transmitted() as f64,
                &timestamp,
                dimensions.clone(),
            ));

            events.push(Self::metric(
                "network_received_bytes",
                network.total_received() as f64,
                &timestamp,
                dimensions,
            ));
        }

        events
    }

    fn metric(
        name: &str,
        value: f64,
        timestamp: &str,
        dimensions: BTreeMap<String, String>,
    ) -> Event {
        Event::Metric {
            name: name.to_owned(),
            value,
            timestamp: timestamp.to_owned(),
            dimensions,
        }
    }
}
