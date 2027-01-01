//! Local per-torrent preferences. Addresses stay out of exported metainfo,
//! log events and SQLite. A private task cannot store or load peer hints.
use std::{
    io::Read,
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use shardis_engine::network::Scope;

use super::*;

const WEEK: u64 = 7 * 86400;
const CACHE_TTL: u64 = 86400;
const MAX_HINTS: usize = 32;

#[derive(Default, Clone, Serialize, Deserialize, Debug, PartialEq, Eq)]
#[serde(default)]
pub struct Rules {
    pub ratio_percent: u32,
    pub seed_minutes: u32,
    pub idle_minutes: u32,
    pub video: bool,
    pub super_seed: bool,
    pub rare: bool,
    pub remember: bool,
    pub high: Vec<u32>,
}

#[derive(Default, Clone, Serialize, Deserialize)]
#[serde(default)]
pub(super) struct Policy {
    pub rules: Rules,
    direct: Vec<(SocketAddr, u64)>,
    recent: Vec<(SocketAddr, u64)>,
    pub web_seeds: Vec<String>,
}

fn location(dir: &Path, key: &str) -> PathBuf {
    dir.join(format!(
        "{}.prefs.json",
        crate::metainfo::metadata_digest(key.as_bytes())
    ))
}

impl Policy {
    fn expire(&mut self, now: u64) -> bool {
        let before = self.direct.len() + self.recent.len();
        for (peers, ttl) in [(&mut self.direct, WEEK), (&mut self.recent, CACHE_TTL)] {
            peers.retain(|&(addr, at)| Scope::Public.allows(addr) && at <= now && now - at < ttl);
            peers.truncate(MAX_HINTS);
        }
        before != self.direct.len() + self.recent.len()
    }

    fn prune(&mut self, now: u64, private: bool) {
        if private {
            self.rules.remember = false;
            self.rules.super_seed = false;
            self.direct.clear();
            self.web_seeds.clear();
        }
        if !self.rules.remember {
            self.recent.clear();
        }
        self.expire(now);
        self.web_seeds.retain(|url| url.len() <= 2048);
        self.web_seeds.truncate(8);
        self.rules.high.sort_unstable();
        self.rules.high.dedup();
    }

    fn read(path: &Path) -> Option<Self> {
        let f = std::fs::File::open(path).ok()?;
        let mut bytes = vec![];
        f.take(1024 * 1024).read_to_end(&mut bytes).ok()?;
        serde_json::from_slice(&bytes).ok()
    }

    fn save(&self, dir: &Path, key: &str) -> Result<()> {
        std::fs::create_dir_all(dir)?;
        let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
        serde_json::to_writer(&mut tmp, self)?;
        tmp.persist(location(dir, key))?;
        Ok(())
    }

    pub(super) fn initial_peers(&self, now: u64, preview: &[SocketAddr]) -> Vec<SocketAddr> {
        let recent = self
            .recent
            .iter()
            .filter(move |(_, t)| *t <= now && now - t < CACHE_TTL)
            .map(|&(addr, _)| addr);
        let direct = self
            .direct
            .iter()
            .filter(move |(_, t)| *t <= now && now - t < WEEK)
            .map(|&(addr, _)| addr);
        let mut seen = HashSet::new();
        // Prefer a port that actually transferred bytes to stale magnet hints.
        recent
            .chain(preview.iter().copied())
            .chain(direct)
            .filter(|addr| seen.insert(addr.ip()))
            .take(MAX_HINTS)
            .collect()
    }
}

pub(super) struct SeedClock {
    start: Instant,
    last: Instant,
    sent: u64,
}

impl SeedClock {
    fn reason(
        &mut self,
        rules: &Rules,
        now: Instant,
        uploaded: u64,
        size: u64,
    ) -> Option<&'static str> {
        if self.sent != uploaded {
            self.sent = uploaded;
            self.last = now;
        }
        let reached = |minutes: u32, at: Instant| {
            minutes > 0 && now.duration_since(at) >= Duration::from_secs(u64::from(minutes) * 60)
        };
        if rules.ratio_percent > 0
            && size != 0
            && u128::from(uploaded) * 100 >= u128::from(size) * u128::from(rules.ratio_percent)
        {
            Some(crate::i18n::text("достигнут коэффициент отдачи"))
        } else if reached(rules.seed_minutes, self.start) {
            Some(crate::i18n::text("истекло время раздачи"))
        } else if reached(rules.idle_minutes, self.last) {
            Some(crate::i18n::text("нет отдачи за указанный период"))
        } else {
            None
        }
    }
}

impl Engine {
    pub(super) fn load_policies(&mut self) {
        let mut failed = false;
        for (key, meta) in &self.meta {
            let path = location(&self.cache, key);
            if let Some(mut policy) = Policy::read(&path) {
                let before = (
                    policy.direct.len(),
                    policy.recent.len(),
                    policy.web_seeds.len(),
                );
                policy.prune(now(), meta.private);
                if policy.direct.is_empty()
                    && policy.recent.is_empty()
                    && policy.web_seeds.is_empty()
                    && policy.rules == Rules::default()
                {
                    failed |= std::fs::remove_file(path).is_err();
                } else {
                    if before
                        != (
                            policy.direct.len(),
                            policy.recent.len(),
                            policy.web_seeds.len(),
                        )
                    {
                        failed |= policy.save(&self.cache, key).is_err();
                    }
                    self.policies.insert(key.clone(), policy);
                }
            }
        }
        if failed {
            self.record(crate::i18n::text("Не удалось удалить устаревшие адреса пиров").into());
        }
    }

    pub(super) fn expire_hints(&mut self) {
        let now = now();
        let mut failed = false;
        for (key, policy) in &mut self.policies {
            if policy.expire(now) {
                failed |= policy.save(&self.cache, key).is_err();
            }
        }
        if failed {
            self.record(crate::i18n::text("Не удалось удалить устаревшие адреса пиров").into());
        }
    }

    pub(super) fn import_hints(&mut self, preview: &Preview) {
        let key = &preview.meta.key;
        self.drop_policy(key);
        if preview.meta.private || (preview.direct.is_empty() && preview.web_seeds.is_empty()) {
            return;
        }
        let mut policy = Policy {
            direct: preview.direct.iter().map(|&addr| (addr, now())).collect(),
            web_seeds: preview.web_seeds.clone(),
            ..Default::default()
        };
        policy.prune(now(), false);
        if policy.save(&self.cache, key).is_err() {
            self.record(crate::i18n::text("Не удалось сохранить локальные источники").into());
        }
        self.policies.insert(key.clone(), policy);
    }

    pub(super) fn drop_policy(&mut self, key: &str) {
        self.policies.remove(key);
        let _ = std::fs::remove_file(location(&self.cache, key));
    }

    pub fn rules(&self, key: &str) -> Result<Rules> {
        ensure!(
            self.meta.contains_key(key),
            crate::i18n::text("Нет метаданных торрента")
        );
        Ok(self
            .policies
            .get(key)
            .map(|p| p.rules.clone())
            .unwrap_or_default())
    }

    pub fn set_rules(&mut self, key: &str, rules: Rules) -> Result<()> {
        let meta = self
            .meta
            .get(key)
            .context(crate::i18n::text("Нет метаданных торрента"))?;
        let mut policy = self.policies.get(key).cloned().unwrap_or_default();
        policy.rules = rules;
        policy.prune(now(), meta.private);
        let known: HashSet<_> = meta.files.iter().map(|f| f.id).collect();
        ensure!(
            policy.rules.high.iter().all(|id| known.contains(id)),
            crate::i18n::text("Нет такого файла")
        );
        policy
            .save(&self.cache, key)
            .context(crate::i18n::text("Не удалось сохранить правила раздачи"))?;
        self.policies.insert(key.to_owned(), policy);
        Ok(())
    }

    pub(super) fn cache_useful(&mut self, run: RunId) {
        let Some(entry) = self
            .queue
            .entries()
            .iter()
            .find(|e| e.run_id() == Some(run))
        else {
            return;
        };
        let key = &entry.torrent().key;
        let Some(policy) = self.policies.get_mut(key).filter(|p| p.rules.remember) else {
            return;
        };
        let Some(Running::Shardis(task)) = self.active.get(&run).map(|a| &a.handle) else {
            return;
        };
        if self.meta.get(key).is_none_or(|m| m.private) {
            return;
        }
        let previous = policy.recent.clone();
        let now = now();
        let expired = policy.expire(now);
        // A peer can fail validation after its first successful exchange.
        // Remove a cached port too, including a previous port on that IP.
        policy.recent.retain(|&(addr, _)| task.allows_hint(addr));
        for address in task.useful() {
            if Scope::Public.allows(address) {
                policy
                    .recent
                    .retain(|&(other, _)| other.ip() != address.ip());
                policy.recent.insert(0, (address, now));
                policy.recent.truncate(MAX_HINTS);
            }
        }
        if (expired || previous != policy.recent) && policy.save(&self.cache, key).is_err() {
            self.record(crate::i18n::text("Не удалось сохранить адреса пиров").into());
        }
    }

    pub(super) async fn apply_seed_rules(&mut self) -> Result<()> {
        let now = Instant::now();
        let mut stop = Vec::new();
        for entry in self.queue.entries() {
            let key = &entry.torrent().key;
            let Some(policy) = self.policies.get(key) else {
                continue;
            };
            let Some(run) = entry.run_id() else { continue };
            if entry.status() != Status::Seeding
                || !entry.complete()
                || !self
                    .snapshot(run)
                    .is_some_and(|s| s.finished && s.phase == Phase::Live)
            {
                self.seeding_since.remove(&run);
                continue;
            }
            let timer = self.seeding_since.entry(run).or_insert(SeedClock {
                start: now,
                last: now,
                sent: entry.uploaded(),
            });
            if let Some(reason) =
                timer.reason(&policy.rules, now, entry.uploaded(), entry.downloaded())
            {
                stop.push((key.clone(), reason));
            }
        }
        for (key, reason) in stop {
            self.apply(Input::Stop(key)).await?;
            self.record(crate::tr_format!(
                "Раздача остановлена — {reason}",
                "Seeding stopped — {reason}"
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timer_resets_only_idle_on_upload_and_compares_exact_ratio() {
        let now = Instant::now();
        let mut timer = SeedClock {
            start: now,
            last: now,
            sent: 0,
        };
        let mut rules = Rules {
            ratio_percent: 150,
            idle_minutes: 1,
            seed_minutes: 5,
            ..Default::default()
        };
        assert!(timer.reason(&rules, now, 149, 100).is_none());
        assert!(timer.reason(&rules, now, 150, 100).is_some());
        assert!(
            timer
                .reason(&rules, now + Duration::from_secs(60), 151, 200)
                .is_none()
        );
        assert!(
            timer
                .reason(&rules, now + Duration::from_secs(120), 151, 200)
                .is_some()
        );
        rules.idle_minutes = 0;
        assert!(
            timer
                .reason(&rules, now + Duration::from_secs(300), 152, 200)
                .is_some()
        );
    }

    #[test]
    fn hints_survive_restart_expire_and_never_enter_a_private_run() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let addr = SocketAddr::from(([1, 1, 1, 1], 59000));
        let local = SocketAddr::from(([127, 0, 0, 1], 80));
        let policy = Policy {
            direct: vec![(addr, 42), (local, 42)],
            ..Default::default()
        };
        policy.save(dir.path(), "job")?;
        let mut p = Policy::read(&location(dir.path(), "job")).unwrap();
        p.prune(50, false);
        assert_eq!(p.initial_peers(50, &[]), [addr]);
        let changed = SocketAddr::new(addr.ip(), 59001);
        p.recent.push((changed, 50));
        assert_eq!(p.initial_peers(51, &[addr]), [changed]);
        assert_eq!(p.initial_peers(50 + CACHE_TTL, &[]), [addr]);
        assert!(p.initial_peers(42 + WEEK, &[]).is_empty());
        p.prune(60, true);
        assert!(p.initial_peers(60, &[]).is_empty());
        Ok(())
    }
}
