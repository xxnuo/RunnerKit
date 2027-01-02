use crate::config::{NodeConfig, PoolConfig};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

const HOST_PROBE_CACHE_TTL: Duration = Duration::from_millis(500);
static HOST_RESOURCES_CACHE: OnceLock<Mutex<Option<(Instant, HostResources)>>> = OnceLock::new();

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct HostResources {
    pub total_cpus: u32,
    pub total_memory_mib: u64,
    pub available_memory_mib: u64,
}

pub fn probe_host_resources() -> HostResources {
    let cache = HOST_RESOURCES_CACHE.get_or_init(|| Mutex::new(None));
    if let Ok(guard) = cache.lock() {
        if let Some((ts, cached)) = *guard {
            if ts.elapsed() < HOST_PROBE_CACHE_TTL {
                return cached;
            }
        }
    }
    let fresh = probe_host_resources_uncached();
    if let Ok(mut guard) = cache.lock() {
        *guard = Some((Instant::now(), fresh));
    }
    fresh
}

fn probe_host_resources_uncached() -> HostResources {
    let total_cpus = std::thread::available_parallelism()
        .map(|n| n.get() as u32)
        .unwrap_or(1);

    #[cfg(target_os = "linux")]
    {
        if let Ok(content) = std::fs::read_to_string("/proc/meminfo") {
            let (total_kib, avail_kib) = parse_linux_meminfo(&content);
            return HostResources {
                total_cpus,
                total_memory_mib: total_kib / 1024,
                available_memory_mib: avail_kib / 1024,
            };
        }
        HostResources {
            total_cpus,
            total_memory_mib: 0,
            available_memory_mib: 0,
        }
    }

    #[cfg(target_os = "macos")]
    {
        let total_memory_mib = std::process::Command::new("sysctl")
            .args(["-n", "hw.memsize"])
            .output()
            .ok()
            .and_then(|o| {
                String::from_utf8_lossy(&o.stdout)
                    .trim()
                    .parse::<u64>()
                    .ok()
            })
            .map(|b| b / (1024 * 1024))
            .unwrap_or(0);
        let available_memory_mib = probe_macos_available_mib().unwrap_or(total_memory_mib / 2);
        return HostResources {
            total_cpus,
            total_memory_mib,
            available_memory_mib,
        };
    }

    #[cfg(windows)]
    {
        #[repr(C)]
        struct MemoryStatusEx {
            dw_length: u32,
            dw_memory_load: u32,
            ull_total_phys: u64,
            ull_avail_phys: u64,
            ull_total_page_file: u64,
            ull_avail_page_file: u64,
            ull_total_virtual: u64,
            ull_avail_virtual: u64,
            ull_avail_extended_virtual: u64,
        }
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GlobalMemoryStatusEx(lp_buffer: *mut MemoryStatusEx) -> i32;
        }
        let mut st: MemoryStatusEx = unsafe { std::mem::zeroed() };
        st.dw_length = std::mem::size_of::<MemoryStatusEx>() as u32;
        if unsafe { GlobalMemoryStatusEx(&mut st) } != 0 {
            return HostResources {
                total_cpus,
                total_memory_mib: st.ull_total_phys / (1024 * 1024),
                available_memory_mib: st.ull_avail_phys / (1024 * 1024),
            };
        }
        return HostResources {
            total_cpus,
            total_memory_mib: 0,
            available_memory_mib: 0,
        };
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
    {
        HostResources {
            total_cpus,
            total_memory_mib: 0,
            available_memory_mib: 0,
        }
    }
}

#[cfg(target_os = "linux")]
fn parse_linux_meminfo(text: &str) -> (u64, u64) {
    let mut total_kib = 0u64;
    let mut avail_kib = 0u64;
    let mut free_kib = 0u64;
    for line in text.lines() {
        let mut parts = line.split_whitespace();
        let Some(key) = parts.next() else {
            continue;
        };
        let Some(val) = parts.next().and_then(|s| s.parse::<u64>().ok()) else {
            continue;
        };
        match key {
            "MemTotal:" => total_kib = val,
            "MemAvailable:" => avail_kib = val,
            "MemFree:" => free_kib = val,
            _ => {}
        }
    }
    if avail_kib == 0 {
        avail_kib = free_kib;
    }
    (total_kib, avail_kib)
}

#[cfg(target_os = "macos")]
fn probe_macos_available_mib() -> Option<u64> {
    let out = std::process::Command::new("vm_stat").output().ok()?;
    let text = String::from_utf8_lossy(&out.stdout);
    let mut page_size = 4096u64;
    let mut free_pages = 0u64;
    for line in text.lines() {
        if let Some(idx) = line.find("page size of ") {
            let rest = &line[idx + "page size of ".len()..];
            if let Some(ps) = rest.split_whitespace().next().and_then(|s| s.parse().ok()) {
                page_size = ps;
            }
        } else if line.starts_with("Pages free:")
            || line.starts_with("Pages inactive:")
            || line.starts_with("Pages speculative:")
        {
            if let Some(val) = line
                .split(':')
                .nth(1)
                .map(|s| s.trim().trim_end_matches('.'))
                .and_then(|s| s.parse::<u64>().ok())
            {
                free_pages = free_pages.saturating_add(val);
            }
        }
    }
    Some((free_pages.saturating_mul(page_size)) / (1024 * 1024))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AcquireDenyReason {
    PoolConcurrencyFull {
        pool: String,
        active: usize,
        max: usize,
    },
    NodeVcpuFull {
        requested: u32,
        allocated: u32,
        max: u32,
    },
    NodeMemoryFull {
        requested_mib: u64,
        allocated_mib: u64,
        max_mib: u64,
    },
    HostMemoryLow {
        requested_mib: u64,
        available_mib: u64,
        reserve_mib: u64,
    },
}

impl std::fmt::Display for AcquireDenyReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PoolConcurrencyFull { pool, active, max } => {
                write!(f, "pool {pool} full ({active}/{max})")
            }
            Self::NodeVcpuFull {
                requested,
                allocated,
                max,
            } => {
                write!(f, "node vCPU budget full ({allocated}+{requested} > {max})")
            }
            Self::NodeMemoryFull {
                requested_mib,
                allocated_mib,
                max_mib,
            } => {
                write!(
                    f,
                    "node memory budget full ({allocated_mib}+{requested_mib} MiB > {max_mib} MiB)"
                )
            }
            Self::HostMemoryLow {
                requested_mib,
                available_mib,
                reserve_mib,
            } => {
                write!(
                    f,
                    "host available memory low ({available_mib} MiB < {requested_mib}+{reserve_mib} MiB)"
                )
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BudgetSnapshot {
    pub max_vcpus: u32,
    pub allocated_vcpus: u32,
    pub max_memory_mib: u64,
    pub allocated_memory_mib: u64,
    pub reserve_memory_mib: u64,
    pub host: HostResources,
    pub pool_active: HashMap<String, usize>,
}

struct BudgetInner {
    max_vcpus: u32,
    max_memory_mib: u64,
    reserve_memory_mib: u64,
    allocated_vcpus: u32,
    allocated_memory_mib: u64,
    pool_active: HashMap<String, usize>,
}

pub type HostProbeFn = Arc<dyn Fn() -> HostResources + Send + Sync>;

#[derive(Clone)]
pub struct ResourceBudget {
    inner: Arc<Mutex<BudgetInner>>,
    probe: HostProbeFn,
    notify: Arc<Notify>,
}

impl ResourceBudget {
    pub fn from_node(node: &NodeConfig, notify: Arc<Notify>) -> Self {
        Self::with_probe(node, notify, Arc::new(probe_host_resources))
    }

    pub fn with_probe(node: &NodeConfig, notify: Arc<Notify>, probe: HostProbeFn) -> Self {
        Self {
            inner: Arc::new(Mutex::new(BudgetInner {
                max_vcpus: node.max_vcpus,
                max_memory_mib: node.max_memory_mib,
                reserve_memory_mib: node.reserve_memory_mib,
                allocated_vcpus: 0,
                allocated_memory_mib: 0,
                pool_active: HashMap::new(),
            })),
            probe,
            notify,
        }
    }

    pub fn try_acquire(&self, pool: &PoolConfig) -> Result<BudgetLease, AcquireDenyReason> {
        let host = (self.probe)();
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());

        let active = *guard.pool_active.get(&pool.name).unwrap_or(&0);
        if active >= pool.max_concurrency {
            return Err(AcquireDenyReason::PoolConcurrencyFull {
                pool: pool.name.clone(),
                active,
                max: pool.max_concurrency,
            });
        }

        if guard.allocated_vcpus.saturating_add(pool.cpus) > guard.max_vcpus {
            return Err(AcquireDenyReason::NodeVcpuFull {
                requested: pool.cpus,
                allocated: guard.allocated_vcpus,
                max: guard.max_vcpus,
            });
        }

        if guard.allocated_memory_mib.saturating_add(pool.memory_mib) > guard.max_memory_mib {
            return Err(AcquireDenyReason::NodeMemoryFull {
                requested_mib: pool.memory_mib,
                allocated_mib: guard.allocated_memory_mib,
                max_mib: guard.max_memory_mib,
            });
        }

        if guard.reserve_memory_mib > 0 && host.available_memory_mib > 0 {
            let required_mib = pool.memory_mib.saturating_add(guard.reserve_memory_mib);
            if host.available_memory_mib < required_mib {
                return Err(AcquireDenyReason::HostMemoryLow {
                    requested_mib: pool.memory_mib,
                    available_mib: host.available_memory_mib,
                    reserve_mib: guard.reserve_memory_mib,
                });
            }
        }

        guard.allocated_vcpus += pool.cpus;
        guard.allocated_memory_mib += pool.memory_mib;
        *guard.pool_active.entry(pool.name.clone()).or_insert(0) += 1;

        Ok(BudgetLease {
            inner: self.inner.clone(),
            notify: self.notify.clone(),
            pool_name: pool.name.clone(),
            cpus: pool.cpus,
            memory_mib: pool.memory_mib,
            released: false,
        })
    }

    pub fn snapshot(&self) -> BudgetSnapshot {
        let host = (self.probe)();
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        BudgetSnapshot {
            max_vcpus: guard.max_vcpus,
            allocated_vcpus: guard.allocated_vcpus,
            max_memory_mib: guard.max_memory_mib,
            allocated_memory_mib: guard.allocated_memory_mib,
            reserve_memory_mib: guard.reserve_memory_mib,
            host,
            pool_active: guard.pool_active.clone(),
        }
    }
}

/// RAII lease releasing reserved pool slot, vCPU, and RAM budget immediately on drop.
pub struct BudgetLease {
    inner: Arc<Mutex<BudgetInner>>,
    notify: Arc<Notify>,
    pool_name: String,
    cpus: u32,
    memory_mib: u64,
    released: bool,
}

impl BudgetLease {
    pub fn pool_name(&self) -> &str {
        &self.pool_name
    }
}

impl Drop for BudgetLease {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard.allocated_vcpus = guard.allocated_vcpus.saturating_sub(self.cpus);
            guard.allocated_memory_mib = guard.allocated_memory_mib.saturating_sub(self.memory_mib);
            if let Some(count) = guard.pool_active.get_mut(&self.pool_name) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    guard.pool_active.remove(&self.pool_name);
                }
            }
        }
        self.notify.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PoolPlatform;

    fn sample_pool(name: &str, cpus: u32, mem: u64, max_c: usize) -> PoolConfig {
        PoolConfig {
            name: name.into(),
            platform: Some(PoolPlatform::Linux),
            image: "img:latest".into(),
            labels: vec!["self-hosted".into(), "linux".into()],
            cpus,
            memory_mib: mem,
            disk_gb: None,
            max_concurrency: max_c,
            toolchain_volume: "vol".into(),
            toolchain_size_gb: 10,
            runner_cmd: None,
            env: HashMap::new(),
            auto_warmup: false,
            standby_count: 0,
            mem_merge: false,
        }
    }

    #[test]
    fn enforces_pool_node_and_host_watermark() {
        let node = NodeConfig {
            name: "test".into(),
            oskit_endpoint: None,
            max_vcpus: 4,
            max_memory_mib: 4096,
            reserve_memory_mib: 1024,
            local_actions_cache_max_gb: 10,
            cache_listen_addr: "127.0.0.1:0".into(),
            cache_advertise_host: "host.oskit.internal".into(),
            cache_auth_token_env: None,
            cache_pull_through: true,
            control_addr: None,
            storage_reclaim_interval_secs: 0,
        };
        let avail = Arc::new(Mutex::new(6000u64));
        let avail_c = avail.clone();
        let notify = Arc::new(Notify::new());
        let budget = ResourceBudget::with_probe(
            &node,
            notify,
            Arc::new(move || HostResources {
                total_cpus: 8,
                total_memory_mib: 8192,
                available_memory_mib: *avail_c.lock().unwrap(),
            }),
        );
        let p = sample_pool("p1", 2, 2048, 2);
        let l1 = budget.try_acquire(&p).unwrap();
        let l2 = budget.try_acquire(&p).unwrap();
        assert!(matches!(
            budget.try_acquire(&p),
            Err(AcquireDenyReason::PoolConcurrencyFull { .. })
        ));
        drop(l2);
        *avail.lock().unwrap() = 2500; // < 2048 + 1024
        assert!(matches!(
            budget.try_acquire(&p),
            Err(AcquireDenyReason::HostMemoryLow { .. })
        ));
        drop(l1);
        *avail.lock().unwrap() = 6000;
        let _l3 = budget.try_acquire(&p).unwrap();
    }
}
