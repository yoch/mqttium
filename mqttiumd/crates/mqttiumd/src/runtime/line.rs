//! The common line: the inputs that the core could not take yet, in the order
//! in which they are tried again. It reads as a queue (`Deref`); only the
//! functions of this module change it, so that what it says of itself (how
//! many change the routes, whether the read of the Wills waits) follows.
//!
//! The packets that wait for one thing more than their turn wait elsewhere
//! (`wide_line`, `publishers`), those of a connection all in one place.
use super::*;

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
}

impl std::ops::Deref for Line {
    type Target = VecDeque<Input>;
    #[inline]
    fn deref(&self) -> &VecDeque<Input> {
        &self.inputs
    }
}

impl Line {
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

    pub(super) fn push_back(&mut self, input: Input) {
        self.insert(self.inputs.len(), input);
    }

    pub(super) fn insert(&mut self, at: usize, input: Input) {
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
        Some(head)
    }

    /// The read of the Wills goes by another way.
    pub(super) fn drop_read_of_wills(&mut self) {
        self.read_of_wills = false;
        self.inputs
            .retain(|input| !matches!(input, Input::DiscoverWills));
        self.retries = self.retries.min(self.inputs.len());
    }

    /// Takes the inputs that `of` names, in their order. Whether the head was
    /// one of them: what is said of the head goes with it.
    pub(super) fn take(&mut self, of: impl Fn(&Input) -> bool) -> (VecDeque<Input>, bool) {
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
    pub(super) fn clear(&mut self) {
        *self = Self::default();
    }
}

impl Extend<Input> for Line {
    fn extend<T: IntoIterator<Item = Input>>(&mut self, inputs: T) {
        for input in inputs {
            self.push_back(input);
        }
    }
}

fn routes(inputs: &VecDeque<Input>) -> usize {
    inputs
        .iter()
        .filter(|input| Runtime::is_route_packet(input))
        .count()
}
