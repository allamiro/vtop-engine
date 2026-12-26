//! A queue in the client for each partition that is read (#736).
//!
//! With one queue for all, a full queue takes every partition out of the
//! client's round, and the round begins at the first ones again. With a queue
//! for each, only the full one is left out, and the source decides whose queue
//! it reads: the topics in turn, and within a topic its partitions in turn. A
//! topic that has given its budget is not asked for the rest of the pass. What
//! the client holds of it stays where it is.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use rdkafka::consumer::base_consumer::PartitionQueue;
use rdkafka::consumer::{BaseConsumer, DefaultConsumerContext};
use rdkafka::error::KafkaResult;
use rdkafka::message::BorrowedMessage;

type Key = (String, i32);

/// How much is read of one partition before the next has its turn. As much as
/// one answer brings of it: a pass of `process-once` makes a batch of each
/// partition it reads, and smaller steps make more and smaller objects.
const STEP: usize = 1 << 20;

/// The client's own events (errors of a broker, say) are looked for after this
/// many records, and whenever nothing is at hand.
const SERVE_EVERY: usize = 1_000;

/// How long is waited at once: the client's own events wake nobody.
const NAP: Duration = Duration::from_millis(20);

/// Says which queues are not empty any more. Told by the client's threads.
#[derive(Debug, Default)]
struct Woken {
    list: Mutex<Vec<usize>>,
    some: Condvar,
}

impl Woken {
    fn tell(&self, at: usize) {
        let mut list = self.list.lock().unwrap_or_else(PoisonError::into_inner);
        list.push(at);
        self.some.notify_one();
    }

    fn take(&self) -> Vec<usize> {
        std::mem::take(&mut *self.list.lock().unwrap_or_else(PoisonError::into_inner))
    }

    fn wait(&self, wait: Duration) {
        let list = self.list.lock().unwrap_or_else(PoisonError::into_inner);
        if list.is_empty() {
            drop(self.some.wait_timeout(list, wait));
        }
    }
}

/// Whose turn it is. Kept free of the client.
#[derive(Debug, Default)]
pub(crate) struct Order {
    /// Which topic each partition is of.
    topic: Vec<usize>,
    /// Partitions with something in their queues, by topic, in turn.
    ready: Vec<VecDeque<usize>>,
    listed: Vec<bool>,
    /// The topics, in turn.
    topics: VecDeque<usize>,
    /// Not read any more in this pass.
    done_topic: Vec<bool>,
    done: Vec<bool>,
    /// What the partition that has its turn gave in it.
    given: usize,
}

impl Order {
    fn new(topic: Vec<usize>) -> Self {
        let topics = topic.iter().max().map_or(0, |last| last + 1);
        let mut order = Self {
            ready: vec![VecDeque::new(); topics],
            listed: vec![false; topic.len()],
            topics: (0..topics).collect(),
            done_topic: vec![false; topics],
            done: vec![false; topic.len()],
            given: 0,
            topic,
        };
        for at in 0..order.topic.len() {
            order.has_some(at);
        }
        order
    }

    fn has_some(&mut self, at: usize) {
        if !std::mem::replace(&mut self.listed[at], true) {
            self.ready[self.topic[at]].push_back(at);
        }
    }

    /// The partition that is to be read, if one has something and may be read.
    fn next(&mut self) -> Option<usize> {
        for _ in 0..self.topics.len() {
            let topic = self.topics[0];
            if !self.done_topic[topic] {
                for _ in 0..self.ready[topic].len() {
                    let at = self.ready[topic][0];
                    if !self.done[at] {
                        return Some(at);
                    }
                    self.ready[topic].rotate_left(1);
                    self.given = 0;
                }
            }
            self.topics.rotate_left(1);
            self.given = 0;
        }
        None
    }

    /// The partition of [`Self::next`] gave this much.
    fn gave(&mut self, bytes: usize) {
        self.given += bytes;
        if self.given >= STEP {
            self.given = 0;
            let topic = self.topics[0];
            self.ready[topic].rotate_left(1);
            self.topics.rotate_left(1);
        }
    }

    /// The partition of [`Self::next`] has nothing.
    fn is_empty(&mut self) {
        let topic = self.topics[0];
        if let Some(at) = self.ready[topic].pop_front() {
            self.listed[at] = false;
        }
        self.given = 0;
        self.topics.rotate_left(1);
    }
}

pub(crate) struct Queues {
    keys: Vec<Key>,
    queues: Vec<PartitionQueue<DefaultConsumerContext>>,
    names: Vec<String>,
    order: Mutex<Order>,
    woken: Arc<Woken>,
    served: AtomicUsize,
}

impl Queues {
    /// A queue for each of `assigned`, which is sorted. Before the partitions are
    /// assigned: from then on nothing of them comes to the shared queue.
    pub(crate) fn split(consumer: &Arc<BaseConsumer>, assigned: &[Key]) -> Option<Self> {
        let woken = Arc::new(Woken::default());
        let mut names: Vec<String> = Vec::new();
        let mut topic = Vec::with_capacity(assigned.len());
        let mut queues = Vec::with_capacity(assigned.len());
        for (at, (name, partition)) in assigned.iter().enumerate() {
            if names.last() != Some(name) {
                names.push(name.clone());
            }
            topic.push(names.len() - 1);
            let mut queue = consumer.split_partition_queue(name, *partition)?;
            let tell = Arc::clone(&woken);
            queue.set_nonempty_callback(move || tell.tell(at));
            queues.push(queue);
        }
        Some(Self {
            keys: assigned.to_vec(),
            queues,
            names,
            order: Mutex::new(Order::new(topic)),
            woken,
            served: AtomicUsize::new(0),
        })
    }

    fn order(&self) -> MutexGuard<'_, Order> {
        self.order.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn begin_pass(&self) {
        let mut order = self.order();
        order.done_topic.fill(false);
        order.done.fill(false);
    }

    /// Read nothing more of this topic in this pass.
    pub(crate) fn topic_is_done(&self, name: &str) {
        if let Ok(at) = self.names.binary_search_by(|of| of.as_str().cmp(name)) {
            let mut order = self.order();
            order.done_topic[at] = true;
            order.given = 0;
        }
    }

    pub(crate) fn partition_is_done(&self, key: &Key) {
        if let Ok(at) = self.keys.binary_search(key) {
            self.order().done[at] = true;
        }
    }

    /// Whether records of it wait here, so the client has not lost it.
    pub(crate) fn holds(&self, key: &Key) -> bool {
        let at = self.keys.binary_search(key);
        at.is_ok_and(|at| self.order().listed[at])
    }

    /// The next record, or an error of the client, within `wait`.
    pub(crate) fn poll<'a>(
        &'a self,
        consumer: &'a BaseConsumer,
        wait: Duration,
    ) -> Option<KafkaResult<BorrowedMessage<'a>>> {
        let deadline = Instant::now() + wait;
        loop {
            if self.served.fetch_add(1, Ordering::Relaxed) >= SERVE_EVERY {
                self.served.store(0, Ordering::Relaxed);
                if let Some(event) = consumer.poll(Duration::ZERO) {
                    return Some(event);
                }
            }
            let mut order = self.order();
            for at in self.woken.take() {
                order.has_some(at);
            }
            while let Some(at) = order.next() {
                match self.queues[at].poll(Duration::ZERO) {
                    Some(Ok(record)) => {
                        order.gave(record.payload_len());
                        return Some(Ok(record));
                    }
                    Some(Err(error)) => return Some(Err(error)),
                    None => order.is_empty(),
                }
            }
            drop(order);
            if let Some(event) = consumer.poll(Duration::ZERO) {
                return Some(event);
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return None;
            }
            self.woken.wait(left.min(NAP));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Topics have their turns one after the other, and so have the partitions
    /// of each. A topic that is done is passed over, and goes on where it stood.
    #[test]
    fn topics_and_their_partitions_take_turns() {
        let mut order = Order::new(vec![0, 0, 0, 1]);
        let read = |order: &mut Order, n: usize| {
            let turns = (0..n).map(|_| {
                let at = order.next().unwrap();
                order.gave(STEP);
                at
            });
            turns.collect::<Vec<_>>()
        };
        assert_eq!(read(&mut order, 8), [0, 3, 1, 3, 2, 3, 0, 3]);
        order.done_topic[0] = true;
        assert_eq!(read(&mut order, 2), [3, 3]);
        order.done_topic[0] = false;
        order.done[1] = true;
        assert_eq!(read(&mut order, 4), [2, 3, 0, 3]);
    }

    #[test]
    fn a_queue_that_is_empty_is_not_asked_until_something_comes() {
        let mut order = Order::new(vec![0, 0]);
        assert_eq!(order.next(), Some(0));
        order.is_empty();
        assert_eq!(order.next(), Some(1));
        order.is_empty();
        assert_eq!(order.next(), None);
        order.has_some(0);
        order.has_some(0);
        assert_eq!((order.next(), order.ready[0].len()), (Some(0), 1));
    }

    /// What a queue still holds from before a seek or a new assignment is not
    /// given: the next record is the one at the new place.
    #[test]
    fn what_was_fetched_before_a_seek_is_not_given_after_it() {
        use rdkafka::consumer::Consumer;
        use rdkafka::message::Message;
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
        use rdkafka::{ClientConfig, Offset, TopicPartitionList};
        let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
        cluster.create_topic("t", 2, 1).unwrap();
        let mut config = ClientConfig::new();
        config
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("group.id", "g")
            .set("enable.auto.commit", "false");
        let producer: BaseProducer = config.create().unwrap();
        for _ in 0..100 {
            let record = BaseRecord::<(), str>::to("t").partition(0);
            producer.send(record.payload("x")).unwrap();
        }
        producer.flush(Duration::from_secs(10)).unwrap();
        let consumer: Arc<BaseConsumer> = Arc::new(config.create().unwrap());
        let keys = [("t".to_owned(), 0), ("t".to_owned(), 1)];
        let assign = |from: i64| {
            let queues = Queues::split(&consumer, &keys).unwrap();
            let mut all = TopicPartitionList::new();
            all.add_partition_offset("t", 0, Offset::Offset(from))
                .unwrap();
            all.add_partition_offset("t", 1, Offset::Beginning).unwrap();
            consumer.assign(&all).unwrap();
            queues
        };
        let wait = Duration::from_secs(20);
        let next = |queues: &Queues| queues.poll(&consumer, wait).unwrap().unwrap().offset();
        let seek = |to: i64| {
            let done = consumer.seek("t", 0, Offset::Offset(to), wait);
            done.unwrap();
        };
        let queues = assign(0);
        for at in 0..10 {
            assert_eq!(next(&queues), at);
        }
        // All of it was in one answer.
        std::thread::sleep(Duration::from_millis(500));
        for to in [50, 5, 98] {
            seek(to);
            assert_eq!(next(&queues), to);
            assert_eq!(next(&queues), to + 1);
        }
        seek(3);
        drop(queues);
        let queues = assign(20);
        for at in 20..100 {
            assert_eq!(next(&queues), at);
        }
        assert!(!queues.holds(&keys[1]) || queues.poll(&consumer, Duration::ZERO).is_none());
        assert!(!queues.holds(&keys[1]), "it has nothing");
    }
}
