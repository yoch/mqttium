//! MQTT over WebSocket (MQTT 5.0 and 3.1.1, section 6): the request that
//! opens the connection, and its frames.
//!
//! Only what does not touch a socket is here: no listener offers it yet.

mod frame;
mod handshake;
