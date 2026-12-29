use crate::error::{BrokerLinkError, Result};
use crate::header::{FrameHeader, FLAG_EXTENDED_META, HEADER_LEN};
use crate::opcode::OpCode;
use bytes::{Bytes, BytesMut};

pub const DEFAULT_MAX_FRAME_SIZE: usize = 64 * 1024 * 1024; // 64 MB

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerFrame {
    pub header: FrameHeader,
    pub metadata: Bytes,
    pub payload: Bytes,
    #[cfg(feature = "latency-hist")]
    pub enqueue_ns: u64,
}

impl BrokerFrame {
    pub fn new(
        opcode: OpCode,
        conn_id: u64,
        sequence_no: u64,
        metadata: impl Into<Bytes>,
        payload: impl Into<Bytes>,
    ) -> Result<Self> {
        let meta_bytes = metadata.into();
        let payload_bytes = payload.into();

        let extended = meta_bytes.len() > u16::MAX as usize;
        if extended {
            let total = 4usize
                .checked_add(meta_bytes.len())
                .and_then(|n| n.checked_add(payload_bytes.len()))
                .ok_or(BrokerLinkError::FrameTooLarge(0, usize::MAX))?;
            if total > DEFAULT_MAX_FRAME_SIZE {
                return Err(BrokerLinkError::FrameTooLarge(
                    total,
                    DEFAULT_MAX_FRAME_SIZE,
                ));
            }
        }
        if payload_bytes.len() > u32::MAX as usize {
            return Err(BrokerLinkError::FrameTooLarge(
                payload_bytes.len(),
                u32::MAX as usize,
            ));
        }

        let mut header = FrameHeader::new(
            opcode,
            conn_id,
            sequence_no,
            if extended { 0 } else { meta_bytes.len() as u16 },
            if extended {
                (4 + meta_bytes.len() + payload_bytes.len()) as u32
            } else {
                payload_bytes.len() as u32
            },
        );
        if extended {
            header.flags |= FLAG_EXTENDED_META;
        }

        Ok(Self {
            header,
            metadata: meta_bytes,
            payload: payload_bytes,
            #[cfg(feature = "latency-hist")]
            enqueue_ns: 0,
        })
    }

    pub fn ping(conn_id: u64, sequence_no: u64) -> Self {
        #[allow(clippy::expect_used)]
        let frame = Self::new(
            OpCode::Ping,
            conn_id,
            sequence_no,
            Bytes::new(),
            Bytes::new(),
        )
        // INVARIANT: Ping frame has zero-length metadata and payload, always within frame size limits.
        .expect("Ping frame within size bounds");
        frame
    }

    pub fn pong(conn_id: u64, sequence_no: u64) -> Self {
        #[allow(clippy::expect_used)]
        let frame = Self::new(
            OpCode::Pong,
            conn_id,
            sequence_no,
            Bytes::new(),
            Bytes::new(),
        )
        // INVARIANT: Pong frame has zero-length metadata and payload, always within frame size limits.
        .expect("Pong frame within size bounds");
        frame
    }

    pub fn total_frame_len(&self) -> usize {
        let extra = if self.header.flags & FLAG_EXTENDED_META != 0 {
            4
        } else {
            0
        };
        HEADER_LEN + extra + self.metadata.len() + self.payload.len()
    }

    pub fn encode(&self, dst: &mut BytesMut) {
        dst.reserve(self.total_frame_len());
        self.header.encode(dst);
        if self.header.flags & FLAG_EXTENDED_META != 0 {
            let meta_len = self.metadata.len() as u32;
            dst.extend_from_slice(&meta_len.to_be_bytes());
        }
        dst.extend_from_slice(&self.metadata);
        dst.extend_from_slice(&self.payload);
    }
}
