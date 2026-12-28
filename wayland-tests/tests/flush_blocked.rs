use std::{
    io::{Read, Write},
    net::Shutdown,
    os::unix::net::UnixStream,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

use rustix::{
    event::{poll, PollFd, PollFlags, Timespec},
    net::{recv, RecvFlags},
};

#[macro_use]
mod helpers;

use helpers::*;

// Object ids used by the `wl_display.sync` requests of a batch
const IDS: std::ops::Range<u32> = 2..12;

// Each `wl_display.sync` is answered with `wl_callback.done` and `wl_display.delete_id`
const REPLY_LEN: usize = 24;

#[derive(Default)]
struct ClientData {
    disconnected: AtomicBool,
}

impl ways::backend::ClientData for ClientData {
    fn disconnected(&self, _: ways::backend::ClientId, _: ways::backend::DisconnectReason) {
        self.disconnected.store(true, Ordering::SeqCst);
    }
}

fn setup() -> (ways::Display<()>, ways::Client, UnixStream, Arc<ClientData>) {
    let display = ways::Display::new().unwrap();
    let (server_socket, client_socket) = UnixStream::pair().unwrap();
    client_socket.set_nonblocking(true).unwrap();
    let data = Arc::new(ClientData::default());
    let client = display.handle().insert_client(server_socket, data.clone()).unwrap();
    (display, client, client_socket, data)
}

// Whether polling the display wakes up within the given time
fn wakes_up(display: &ways::Display<()>, secs: i64) -> bool {
    let timeout = Timespec { tv_sec: secs, tv_nsec: 0 };
    poll(&mut [PollFd::new(display, PollFlags::IN)], Some(&timeout)).unwrap() > 0
}

// Send requests without reading the replies, until some of them don't fit in the socket
//
// Returns the total size of the replies.
fn fill_socket(display: &mut ways::Display<()>, socket: &mut UnixStream) -> usize {
    let batch: Vec<u8> =
        IDS.flat_map(|id| [1, 12 << 16, id]).flat_map(|word: u32| word.to_ne_bytes()).collect();
    let mut peeked = Vec::new();
    let mut expected = 0;
    loop {
        socket.write_all(&batch).unwrap();
        display.dispatch_clients(&mut ()).unwrap();
        display.flush_clients().unwrap();
        expected += IDS.len() * REPLY_LEN;

        peeked.resize(expected, 0);
        let (received, _) = recv(&*socket, &mut peeked[..], RecvFlags::PEEK).unwrap();
        if received < expected {
            return expected;
        }
    }
}

// Read all the replies, only dispatching the server when polling it wakes up
fn drain_socket(
    display: &mut ways::Display<()>,
    socket: &mut UnixStream,
    expected: usize,
    mut dispatch: impl FnMut(&mut ways::Display<()>),
) {
    let mut replies = Vec::new();
    loop {
        // This reads everything available, and then fails with `WouldBlock`
        socket.read_to_end(&mut replies).unwrap_err();
        if replies.len() >= expected {
            break;
        }
        assert!(wakes_up(display, 1), "received {} of {expected} bytes", replies.len());
        dispatch(display);
    }

    assert_eq!(replies.len(), expected);
    for (reply, id) in replies.chunks(REPLY_LEN).zip(IDS.cycle()) {
        let words = [id, 12 << 16, 0, 1, 12 << 16 | 1, id];
        assert!(reply.iter().copied().eq(words.into_iter().flat_map(u32::to_ne_bytes)));
    }
}

#[test]
fn flush_when_writable() {
    let (mut display, client, mut socket, data) = setup();

    let expected = fill_socket(&mut display, &mut socket);
    assert!(!wakes_up(&display, 0));
    drain_socket(&mut display, &mut socket, expected, |display| {
        display.dispatch_clients(&mut ()).unwrap();
    });
    assert!(!wakes_up(&display, 0));

    // This can happen repeatedly, and also works when dispatching a single client
    let expected = fill_socket(&mut display, &mut socket);
    assert!(!wakes_up(&display, 0));
    drain_socket(&mut display, &mut socket, expected, |display| {
        // This may return `WouldBlock`, as there are no requests
        let _ = display.backend().dispatch_single_client(&mut (), client.id());
    });
    assert!(!wakes_up(&display, 0));

    assert!(!data.disconnected.load(Ordering::SeqCst));
}

#[test]
fn disconnect_while_blocked() {
    let (mut display, _, mut socket, data) = setup();
    fill_socket(&mut display, &mut socket);

    drop(socket);
    assert!(wakes_up(&display, 1));
    display.dispatch_clients(&mut ()).unwrap();
    assert!(data.disconnected.load(Ordering::SeqCst));
    assert!(!wakes_up(&display, 0));
}

#[test]
fn flush_error_while_blocked() {
    let (mut display, _, mut socket, _) = setup();
    fill_socket(&mut display, &mut socket);

    // The socket of the server is now writable, but writing to it fails
    socket.shutdown(Shutdown::Read).unwrap();
    socket.read_to_end(&mut Vec::new()).unwrap();
    assert!(wakes_up(&display, 1));
    display.dispatch_clients(&mut ()).unwrap();
    assert!(!wakes_up(&display, 0));
}
