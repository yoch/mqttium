//! The common line: the inputs that the core could not take yet, in the order
//! in which they are tried again. It reads as a queue (`Deref`); only the
//! functions of this module change it, so that what it says of itself (how
//! many change the routes, whether the read of the Wills waits) follows.
//!
//! The packets that wait for one thing more than their turn wait aside
//! (`wide_line`, `publishers`), those of a connection all in one place: here,
//! or in one of these two. A packet that goes from one place to another still
//! counts for its connection.
use super::*;
use mqttiumd_core::owner::WideSender;

#[derive(Default)]
pub(super) struct Line {
    inputs: VecDeque<Input>,
    /// How many change the routes, or are read against them
    /// (`Runtime::is_route_packet`).
    routes: usize,
    /// The read of the Wills (`Runtime::ask_for_wills`) waits.
    read_of_wills: bool,
    /// How many may be tried again, from the oldest, because what they wait for
    /// may be there: an answer of the store, the terminal receipt of a frame or
    /// a closed connection (each can end an exchange and return its credit), or
    /// effects the adapters accepted. The head is served ahead of everything
    /// else; when it still cannot be served it keeps its place and the retries
    /// stop, so a wake costs one failed attempt whatever the number of inputs
    /// that wait, and nothing behind the head overtakes it.
    retries: usize,
    /// The refusal of the head. If it lacks a receipt, only a collection brings
    /// one back, so no other wake grants a retry. If it waits for a client, the
    /// read of the Wills goes past it (`Runtime::head_waits_for_a_client`).
    refusal: Option<Park>,
    /// The packets that wait for the wide command in flight, by connection, the
    /// first of each a message that found no place or one that came after such a
    /// message; none for the Wills, which wait in the store. Whoever was served
    /// goes behind the others.
    wide: VecDeque<(WideSender, VecDeque<Input>)>,
    /// How many they are.
    wide_packets: usize,
    /// The packets that wait for memory, by connection, the message first.
    publishers: BTreeMap<ConnectionGeneration, VecDeque<Input>>,
    /// How many they are.
    publisher_packets: usize,
    /// How many packets each connection has, here and aside.
    by_conn: SegmentedMap<ConnectionGeneration, usize>,
}

impl std::ops::Deref for Line {
    type Target = VecDeque<Input>;
    #[inline]
    fn deref(&self) -> &VecDeque<Input> {
        &self.inputs
    }
}

impl Line {
    pub(super) fn with_limit(connections: usize) -> Self {
        Self {
            by_conn: SegmentedMap::with_limit(connections),
            ..Self::default()
        }
    }

    /// How many packets of `connection` wait, here and aside.
    #[inline]
    pub(super) fn packets_of(&self, connection: ConnectionGeneration) -> usize {
        if self.by_conn.is_empty() {
            return 0;
        }
        self.by_conn.get(&connection).copied().unwrap_or(0)
    }

    #[inline]
    pub(super) fn holds_packets_of(&self, connection: ConnectionGeneration) -> bool {
        self.packets_of(connection) != 0
    }

    /// The packets that wait aside.
    pub(super) fn aside(&self) -> impl Iterator<Item = &Input> {
        (self.wide.iter().flat_map(|(_, packets)| packets))
            .chain(self.publishers.values().flatten())
    }

    /// Every input that waits, here and aside.
    pub(super) fn all(&self) -> impl Iterator<Item = &Input> {
        self.inputs.iter().chain(self.aside())
    }

    /// How many packets wait for the wide command in flight.
    #[inline]
    pub(super) fn wide_packets(&self) -> usize {
        self.wide_packets
    }

    /// How many packets wait for memory.
    #[inline]
    pub(super) fn publisher_packets(&self) -> usize {
        self.publisher_packets
    }

    /// Whether an input that changes the routes, or is read against them, waits.
    #[inline]
    pub(super) fn holds_routes(&self) -> bool {
        #[cfg(test)]
        assert_eq!(self.routes, routes(&self.inputs), "routes_out_of_step");
        self.routes != 0
    }

    #[inline]
    pub(super) fn holds_read_of_wills(&self) -> bool {
        self.read_of_wills
    }

    /// Whether the page of a Will waits: at the head, where it keeps the room of
    /// an answer (`Runtime::defer_will_page`).
    #[inline]
    pub(super) fn holds_will_page(&self) -> bool {
        matches!(self.inputs.front(), Some(Input::WillPage { .. }))
    }

    #[inline]
    pub(super) fn retries(&self) -> usize {
        self.retries
    }

    /// Every input that waits may be tried again.
    #[inline]
    pub(super) fn retry(&mut self) {
        self.retries = self.inputs.len();
    }

    /// None is tried again before something wakes the line.
    #[inline]
    pub(super) fn rest(&mut self) {
        self.retries = 0;
    }

    #[inline]
    pub(super) fn refusal(&self) -> Option<Park> {
        self.refusal
    }

    /// The input that is, or is to be, at the head lacks something.
    #[inline]
    pub(super) fn refused(&mut self, park: Option<Park>) {
        self.refusal = park;
    }

    /// `input` waits behind the others, or behind the packets of its connection
    /// that wait aside. Whether it is in the common line.
    pub(super) fn push_back(&mut self, input: Input) -> bool {
        if let Some(connection) = deferral_connection(&input) {
            let of = WideSender::Client(connection);
            let (aside, packets) = if let Some(aside) = self.publishers.get_mut(&connection) {
                (aside, &mut self.publisher_packets)
            } else if let Some((_, aside)) = self.wide.iter_mut().find(|(one, _)| *one == of) {
                (aside, &mut self.wide_packets)
            } else {
                self.insert(self.inputs.len(), input);
                return true;
            };
            aside.push_back(input);
            *packets += 1;
            *self.by_conn.get_or_insert_default(connection) += 1;
            return false;
        }
        self.insert(self.inputs.len(), input);
        true
    }

    /// `input` waits in the common line, at the place `at`.
    pub(super) fn insert(&mut self, at: usize, input: Input) {
        if let Some(connection) = deferral_connection(&input) {
            *self.by_conn.get_or_insert_default(connection) += 1;
        }
        self.put(at, input);
    }

    /// `insert`, of a packet that its connection has already here.
    fn put(&mut self, at: usize, input: Input) {
        self.routes += usize::from(Runtime::is_route_packet(&input));
        self.read_of_wills |= matches!(input, Input::DiscoverWills);
        self.inputs.insert(at, input);
    }

    /// The head is taken to be tried: nothing is refused any more.
    pub(super) fn pop_front(&mut self) -> Option<Input> {
        self.refusal = None;
        let head = self.inputs.pop_front()?;
        self.routes -= usize::from(Runtime::is_route_packet(&head));
        self.read_of_wills &= !matches!(head, Input::DiscoverWills);
        self.retries = self.retries.min(self.inputs.len());
        if let Some(connection) = deferral_connection(&head)
            && let Some(packets) = self.by_conn.get_mut(&connection)
        {
            *packets -= 1;
            if *packets == 0 {
                self.by_conn.remove(&connection);
            }
        }
        Some(head)
    }

    /// The read of the Wills goes by another way.
    pub(super) fn drop_read_of_wills(&mut self) {
        self.read_of_wills = false;
        self.inputs
            .retain(|input| !matches!(input, Input::DiscoverWills));
        self.retries = self.retries.min(self.inputs.len());
    }

    /// All that `connection` has here waits for the wide command in flight,
    /// behind `refused`. Whether the head was of them.
    pub(super) fn step_aside(
        &mut self,
        connection: ConnectionGeneration,
        refused: Option<Input>,
    ) -> bool {
        let (mut packets, head) = self.take_behind(connection, refused);
        self.wide_packets += packets.len();
        let of = WideSender::Client(connection);
        if let Some((_, before)) = self.wide.iter_mut().find(|(one, _)| *one == of) {
            before.append(&mut packets);
        } else if !packets.is_empty() {
            self.wide.push_back((of, packets));
        }
        head
    }

    /// All that `publisher` has here waits for memory, behind `message`. Whether
    /// the head was of them.
    pub(super) fn waits_for_memory(
        &mut self,
        publisher: ConnectionGeneration,
        message: Input,
    ) -> bool {
        let (packets, head) = self.take_behind(publisher, Some(message));
        self.publisher_packets += packets.len();
        let before = self.publishers.insert(publisher, packets);
        debug_assert!(before.is_none(), "{publisher:?} waits twice");
        head
    }

    /// `first`, then all that `connection` has in the common line, out of it.
    fn take_behind(
        &mut self,
        connection: ConnectionGeneration,
        first: Option<Input>,
    ) -> (VecDeque<Input>, bool) {
        let (mut packets, head) = if self.holds_packets_of(connection) {
            self.take(|input| deferral_connection(input) == Some(connection))
        } else {
            Default::default()
        };
        if let Some(first) = first {
            debug_assert_eq!(deferral_connection(&first), Some(connection));
            *self.by_conn.get_or_insert_default(connection) += 1;
            packets.push_front(first);
        }
        (packets, head)
    }

    /// What `connection` has aside goes behind the common line.
    pub(super) fn back_to_line(&mut self, connection: ConnectionGeneration) {
        let of = WideSender::Client(connection);
        let packets = if let Some(packets) = self.publishers.remove(&connection) {
            self.publisher_packets -= packets.len();
            packets
        } else if let Some(at) = self.wide.iter().position(|(one, _)| *one == of) {
            let (_, packets) = self.wide.remove(at).expect("found");
            self.wide_packets -= packets.len();
            packets
        } else {
            return;
        };
        for input in packets {
            self.put(self.inputs.len(), input);
        }
    }

    /// The packets of `publisher` that waited for memory leave.
    pub(super) fn publisher_leaves(&mut self, publisher: ConnectionGeneration) -> VecDeque<Input> {
        let packets = self.publishers.remove(&publisher).unwrap_or_default();
        self.publisher_packets -= packets.len();
        if !packets.is_empty() {
            self.by_conn.remove(&publisher);
        }
        packets
    }

    /// All that waits of `connection`, which is closed, leaves. Whether the head
    /// was of it.
    pub(super) fn seal(&mut self, connection: ConnectionGeneration) -> (VecDeque<Input>, bool) {
        self.back_to_line(connection);
        self.by_conn.remove(&connection);
        self.take(|input| input_connection(input) == Some(connection))
    }

    /// Whether anybody waits for the wide command in flight.
    #[inline]
    pub(super) fn holds_wide(&self) -> bool {
        !self.wide.is_empty()
    }

    /// Who has waited for it the longest.
    pub(super) fn first_wide(&self) -> Option<WideSender> {
        self.wide.front().map(|(sender, _)| *sender)
    }

    /// The Wills wait for it too, behind the others.
    pub(super) fn wills_wait(&mut self) {
        if !self.wide.iter().any(|(one, _)| *one == WideSender::Wills) {
            self.wide.push_back((WideSender::Wills, VecDeque::new()));
        }
    }

    /// The Wills wait no more.
    pub(super) fn wills_go(&mut self) {
        self.wide.retain(|(one, _)| *one != WideSender::Wills);
    }

    /// Takes the inputs that `of` names, in their order. Whether the head was
    /// one of them: what is said of the head goes with it.
    fn take(&mut self, of: impl Fn(&Input) -> bool) -> (VecDeque<Input>, bool) {
        if !self.inputs.iter().any(&of) {
            return (VecDeque::new(), false);
        }
        let head = self.inputs.front().is_some_and(&of);
        if head {
            self.refusal = None;
        }
        let (taken, left) = std::mem::take(&mut self.inputs)
            .into_iter()
            .partition::<VecDeque<_>, _>(of);
        self.inputs = left;
        self.routes -= routes(&taken);
        self.retries = self.retries.min(self.inputs.len());
        (taken, head)
    }

    #[cfg(test)]
    pub(super) fn check(&self, open: impl Fn(ConnectionGeneration) -> bool) {
        let one = |sum: usize, _: &Input| sum + 1;
        let wide = self.wide.iter().flat_map(|(_, packets)| packets);
        assert_eq!(self.wide_packets, wide.fold(0, one));
        assert_eq!(
            self.publisher_packets,
            self.publishers.values().flatten().fold(0, one)
        );
        let mut by_conn = BTreeMap::new();
        for connection in self.all().filter_map(deferral_connection) {
            *by_conn.entry(connection).or_insert(0) += 1;
        }
        assert_eq!(self.by_conn.len(), by_conn.len());
        for (connection, packets) in by_conn {
            assert_eq!(self.packets_of(connection), packets, "{connection:?}");
        }
        for (sender, packets) in &self.wide {
            let WideSender::Client(connection) = sender else {
                assert!(packets.is_empty(), "the Wills have packets aside");
                continue;
            };
            let of = |input| deferral_connection(input) == Some(*connection);
            assert!(packets.iter().all(of));
            assert!(!packets.is_empty(), "nothing of {connection:?} waits aside");
            assert!(open(*connection), "{connection:?} is gone, with packets");
        }
    }

    #[cfg(test)]
    pub(super) fn clear(&mut self) {
        *self = Self::default();
    }
}

fn routes(inputs: &VecDeque<Input>) -> usize {
    inputs
        .iter()
        .filter(|input| Runtime::is_route_packet(input))
        .count()
}
