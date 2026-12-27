//! Inline-or-heap byte buffer for small MQTT control frames, incoming bodies,
//! and PUBLISH headers.

/// Inline byte buffer for small MQTT control frames, incoming bodies, and
/// PUBLISH headers (PUBACK = 4 B, PUBREC/PUBREL/PUBCOMP = 4 B, PINGRESP = 2 B,
/// CONNACK = 24 B, short PUBLISH headers <= 30 B). Choosing 30 keeps
/// `size_of::<FrameBytes>() == 32` (matching `Vec<u8>` + tag) while avoiding
/// heap allocations on control and short PUBLISH frames.
pub const INLINE_FRAME_CAP: usize = 30;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FrameBytes {
    Inline {
        buf: [u8; INLINE_FRAME_CAP],
        len: u8,
    },
    Heap(Vec<u8>),
}

impl FrameBytes {
    /// Lengthens the content to `len` with zeros, in the room reserved by
    /// [`Self::try_with_capacity`] or [`Self::try_grow`]; a shorter or equal
    /// `len` changes nothing.
    #[inline]
    pub fn zero_to(&mut self, len: usize) {
        match self {
            Self::Inline { buf, len: cur } => {
                let cur_len = usize::from(*cur);
                if len > cur_len {
                    buf[cur_len..len].fill(0);
                    *cur = len as u8;
                }
            }
            Self::Heap(vec) => {
                if len > vec.len() {
                    vec.resize(len, 0);
                }
            }
        }
    }

    #[inline]
    #[must_use]
    pub const fn empty() -> Self {
        Self::Inline {
            buf: [0u8; INLINE_FRAME_CAP],
            len: 0,
        }
    }

    #[inline]
    #[must_use]
    pub fn from_slice(bytes: &[u8]) -> Self {
        if bytes.len() <= INLINE_FRAME_CAP {
            let mut buf = [0u8; INLINE_FRAME_CAP];
            buf[..bytes.len()].copy_from_slice(bytes);
            Self::Inline {
                buf,
                len: bytes.len() as u8,
            }
        } else {
            Self::Heap(bytes.to_vec())
        }
    }

    #[inline]
    pub fn try_with_capacity(cap: usize) -> Result<Self, std::collections::TryReserveError> {
        if cap <= INLINE_FRAME_CAP {
            Ok(Self::empty())
        } else {
            let mut vec = Vec::new();
            vec.try_reserve_exact(cap)?;
            Ok(Self::Heap(vec))
        }
    }

    /// The bytes of content it holds without another allocation.
    #[inline]
    #[must_use]
    pub fn room(&self) -> usize {
        match self {
            Self::Inline { .. } => INLINE_FRAME_CAP,
            Self::Heap(vec) => vec.capacity(),
        }
    }

    /// Reserves room for `cap` bytes of content in all, no more, unless
    /// there is as much already.
    #[inline]
    pub fn try_grow(&mut self, cap: usize) -> Result<(), std::collections::TryReserveError> {
        match self {
            Self::Inline { .. } if cap <= INLINE_FRAME_CAP => Ok(()),
            Self::Inline { buf, len } => {
                let mut vec = Vec::new();
                vec.try_reserve_exact(cap)?;
                vec.extend_from_slice(&buf[..usize::from(*len)]);
                *self = Self::Heap(vec);
                Ok(())
            }
            Self::Heap(vec) => vec.try_reserve_exact(cap.saturating_sub(vec.len())),
        }
    }

    #[inline]
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        match self {
            Self::Inline { buf, len } => &buf[..usize::from(*len)],
            Self::Heap(vec) => vec.as_slice(),
        }
    }

    #[inline]
    #[must_use]
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        match self {
            Self::Inline { buf, len } => &mut buf[..usize::from(*len)],
            Self::Heap(vec) => vec.as_mut_slice(),
        }
    }

    #[inline]
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::Inline { len, .. } => usize::from(*len),
            Self::Heap(vec) => vec.len(),
        }
    }

    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn push(&mut self, byte: u8) {
        match self {
            Self::Inline { buf, len } if usize::from(*len) < INLINE_FRAME_CAP => {
                buf[usize::from(*len)] = byte;
                *len += 1;
            }
            Self::Inline { buf, len } => {
                let mut vec = Vec::with_capacity(usize::from(*len) + 16);
                vec.extend_from_slice(&buf[..usize::from(*len)]);
                vec.push(byte);
                *self = Self::Heap(vec);
            }
            Self::Heap(vec) => vec.push(byte),
        }
    }

    #[inline]
    pub fn extend_from_slice(&mut self, slice: &[u8]) {
        if slice.is_empty() {
            return;
        }
        match self {
            Self::Inline { buf, len } => {
                let cur = usize::from(*len);
                let new_len = cur + slice.len();
                if new_len <= INLINE_FRAME_CAP {
                    buf[cur..new_len].copy_from_slice(slice);
                    *len = new_len as u8;
                    return;
                }
            }
            Self::Heap(_) => {}
        }
        self.extend_from_slice_slow(slice);
    }

    /// The bytes do not fit the inline buffer: the frame moves to, or is
    /// already on, the heap.
    #[cold]
    #[inline(never)]
    fn extend_from_slice_slow(&mut self, slice: &[u8]) {
        match self {
            Self::Inline { buf, len } => {
                let cur = usize::from(*len);
                let mut vec = Vec::with_capacity((cur + slice.len()).max(64));
                vec.extend_from_slice(&buf[..cur]);
                vec.extend_from_slice(slice);
                *self = Self::Heap(vec);
            }
            Self::Heap(vec) => vec.extend_from_slice(slice),
        }
    }
}

impl Default for FrameBytes {
    #[inline]
    fn default() -> Self {
        Self::empty()
    }
}

impl From<Vec<u8>> for FrameBytes {
    #[inline]
    fn from(vec: Vec<u8>) -> Self {
        Self::Heap(vec)
    }
}

impl PartialEq<[u8]> for FrameBytes {
    #[inline]
    fn eq(&self, other: &[u8]) -> bool {
        self.as_slice() == other
    }
}

impl<const N: usize> PartialEq<[u8; N]> for FrameBytes {
    #[inline]
    fn eq(&self, other: &[u8; N]) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl std::ops::Deref for FrameBytes {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl std::ops::DerefMut for FrameBytes {
    #[inline]
    fn deref_mut(&mut self) -> &mut [u8] {
        self.as_mut_slice()
    }
}
