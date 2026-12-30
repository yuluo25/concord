use std::future::poll_fn;
use std::pin::pin;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::time::Duration;

use futures_util::future::join;
use tokio::time::{Instant, timeout_at};

use super::exchange::{Answer, Client, Connection, Destination, Operation};
use super::metrics::Timings;
use super::{Fault, Request, Trial};

const QUICK_CHECKS: u32 = 5;
const DEEP_CHECKS: u32 = 10;
const ROUNDS: u32 = 3;
const CHECK_TIMEOUT: Duration = Duration::from_secs(5);

impl Trial {
    pub(super) async fn fresh<'a>(
        &mut self,
        endpoint: &Destination<'a>,
        deep: bool,
    ) -> Result<Option<Connection<'a>>, Fault> {
        let now = Instant::now();
        let window = self.deadline - now;
        let end = if deep {
            now + (window / 3).max(CHECK_TIMEOUT).min(window)
        } else {
            self.deadline
        };
        let mut retained = None;
        for _ in 0..if deep { DEEP_CHECKS } else { QUICK_CHECKS } {
            let now = Instant::now();
            if now >= end {
                self.report.breakdown.request_error = Some(Fault::Timeout);
                self.report.error.get_or_insert(Fault::Timeout);
                break;
            }
            self.report.attempts += 1;
            let until = end.min(now + CHECK_TIMEOUT);
            let fault = match endpoint
                .send(Operation::Latency, &mut self.client, until)
                .await
            {
                Ok((answer, connection)) if answer.success() => {
                    self.measurements.observe(Operation::Latency, answer);
                    if deep && connection.is_some() {
                        retained = connection;
                    }
                    continue;
                }
                Ok((answer, _)) if answer.status >= 500 => Fault::Status,
                Ok(_) => return Err(Fault::Status),
                Err(fault @ (Fault::Connect | Fault::Timeout)) => fault,
                Err(fault) => return Err(fault),
            };
            self.report.breakdown.request_error.get_or_insert(fault);
            self.report.error.get_or_insert(fault);
        }
        Ok(retained)
    }

    pub(super) async fn transfers(
        &mut self,
        endpoint: &Destination<'_>,
        mut connection: Option<Connection<'_>>,
        request: &Request,
    ) -> Result<(), Fault> {
        let now = Instant::now();
        let idle_end = now + CHECK_TIMEOUT.min((self.deadline - now) / 4);
        for _ in 0..QUICK_CHECKS {
            if connection.is_none() || Instant::now() >= idle_end {
                break;
            }
            ping(&mut connection, &mut self.measurements.reused, idle_end).await?;
        }
        let mut slots = ROUNDS * 2 + u32::from(request.service.is_some());
        let mut send_uploads = true;
        let mut send_downloads = true;
        for round in 0..ROUNDS {
            let half = request.budget / 2;
            for (op, enabled) in [
                (Operation::Upload(portion(half, round)), &mut send_uploads),
                (
                    Operation::Download(portion(request.budget - half, round)),
                    &mut send_downloads,
                ),
            ] {
                let now = Instant::now();
                let end = now + (self.deadline - now) / slots;
                slots -= 1;
                if !*enabled {
                    continue;
                }
                if now >= end {
                    return Err(Fault::Timeout);
                }
                let (phase, timing) = match op {
                    Operation::Upload(_) => (
                        &mut self.report.breakdown.upload,
                        &mut self.measurements.during_upload,
                    ),
                    _ => (
                        &mut self.report.breakdown.download,
                        &mut self.measurements.during_download,
                    ),
                };
                phase.attempts += 1;
                let (result, probe) =
                    transfer(endpoint, &mut self.client, op, &mut connection, timing, end).await;
                let fault = match result {
                    Ok(answer) if answer.success() => {
                        phase.samples += 1;
                        self.measurements.observe(op, answer);
                        probe?;
                        continue;
                    }
                    Ok(answer) => {
                        if answer.status == 429 {
                            phase.error = Some(Fault::Status);
                            return Err(Fault::Status);
                        }
                        *enabled = answer.status >= 500;
                        Fault::Status
                    }
                    Err(fault) => fault,
                };
                phase.error.get_or_insert(fault);
                self.report.error.get_or_insert(fault);
                if matches!(fault, Fault::Route | Fault::Tls) {
                    return Err(fault);
                }
                probe?;
            }
        }
        Ok(())
    }
}

fn portion(total: u32, round: u32) -> u32 {
    let through = |n| total * (n * (n + 1)) / (ROUNDS * (ROUNDS + 1));
    through(round + 1) - through(round)
}

impl Answer {
    fn success(&self) -> bool {
        (200..300).contains(&self.status)
    }
}

async fn ping(
    connection: &mut Option<Connection<'_>>,
    timing: &mut Timings,
    end: Instant,
) -> Result<(), Fault> {
    let Some(live) = connection else {
        return Ok(());
    };
    let now = Instant::now();
    if now >= end {
        return Ok(());
    }
    timing.attempts += 1;
    let result = timeout_at(end.min(now + CHECK_TIMEOUT), live.ping())
        .await
        .unwrap_or(Err(Fault::Timeout));
    if !live.reusable {
        *connection = None;
    }
    match result {
        Ok(answer) if answer.success() => timing.times.push(answer.elapsed.as_secs_f64() * 1000.),
        Ok(answer) => {
            timing.error = Some(Fault::Status);
            if answer.status == 429 {
                return Err(Fault::Status);
            }
        }
        Err(fault) => timing.error = Some(fault),
    }
    Ok(())
}

async fn transfer(
    endpoint: &Destination<'_>,
    client: &mut Client,
    op: Operation,
    connection: &mut Option<Connection<'_>>,
    timing: &mut Timings,
    end: Instant,
) -> (Result<Answer, Fault>, Result<(), Fault>) {
    let used = client.used.clone();
    let before = used.load(Ordering::Relaxed);
    let can_probe = connection.is_some();
    let mut run = pin!(endpoint.send(op, client, end));
    // Only this transfer can change the byte count. Its pending poll also arms the next wake.
    let completed = poll_fn(|cx| {
        if let Poll::Ready(result) = run.as_mut().poll(cx) {
            return Poll::Ready(Some(result));
        }
        let bytes = used.load(Ordering::Relaxed) - before;
        if can_probe && bytes > 0 && !matches!(op, Operation::Download(n) if bytes >= u64::from(n))
        {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    })
    .await;
    let (probe, result) = match completed {
        Some(result) => (Ok(()), result),
        None => join(ping(connection, timing, end), run).await,
    };
    (result.map(|(answer, _)| answer), probe)
}
