use std::net::TcpListener;
use std::process::ExitCode;
use std::sync::Arc;

use kvlite::server;
use kvlite::store::{Durability, Store};

const USAGE: &str = "usage: kvlite [--addr HOST:PORT] [--wal PATH] [--sync MODE]
       kvlite --cluster --id N --peers 1=H:P,2=H:P,3=H:P --clients 1=H:P,2=H:P,3=H:P [--data DIR]

  --addr  address to listen on  (default 127.0.0.1:6380)
  --wal   write-ahead log file   (default kvlite.wal)
  --sync  group   batch concurrent writes into shared fsyncs (default)
          each    fsync every write on its own (slow, for comparison)
          none    never fsync (fast; a power cut can lose recent writes)

cluster mode (Raft replication):
  --id       this node's id
  --peers    Raft address of every node, including this one
  --clients  client address of every node (used for -MOVED redirects)
  --data     directory for Raft state (default kvlite-data)";

fn main() -> ExitCode {
    let mut addr = "127.0.0.1:6380".to_string();
    let mut wal = "kvlite.wal".to_string();
    let mut durability = Durability::Group;
    let (mut cluster, mut id, mut peers, mut clients, mut data) = (
        false,
        0u64,
        String::new(),
        String::new(),
        "kvlite-data".to_string(),
    );

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        // Every flag below except --cluster and --help needs a value after it.
        let mut value = || match args.next() {
            Some(v) if !v.starts_with("--") => Ok(v),
            _ => Err(format!("{arg} needs a value")),
        };
        let parsed: Result<(), String> = match arg.as_str() {
            "--addr" => value().map(|v| addr = v),
            "--wal" => value().map(|v| wal = v),
            "--sync" => value().and_then(|v| {
                durability = match v.as_str() {
                    "group" => Durability::Group,
                    "each" => Durability::EachWrite,
                    "none" => Durability::None,
                    _ => return Err("--sync takes group, each or none".into()),
                };
                Ok(())
            }),
            "--cluster" => {
                cluster = true;
                Ok(())
            }
            "--id" => value().and_then(|v| {
                id = v
                    .parse()
                    .map_err(|_| format!("--id must be a whole number, got '{v}'"))?;
                Ok(())
            }),
            "--peers" => value().map(|v| peers = v),
            "--clients" => value().map(|v| clients = v),
            "--data" => value().map(|v| data = v),
            "-h" | "--help" => {
                println!("{USAGE}");
                return ExitCode::SUCCESS;
            }
            other => Err(format!("unknown argument '{other}'")),
        };
        if let Err(msg) = parsed {
            eprintln!("{msg}\n\n{USAGE}");
            return ExitCode::FAILURE;
        }
    }

    if cluster {
        return run_cluster(id, &peers, &clients, &data);
    }

    let store = match Store::open(&wal, durability) {
        Ok(s) => Arc::new(s),
        Err(e) => {
            eprintln!("could not open {wal}: {e}");
            return ExitCode::FAILURE;
        }
    };
    let listener = match TcpListener::bind(&addr) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("could not listen on {addr}: {e}");
            return ExitCode::FAILURE;
        }
    };

    // Tests read this line to find the port when started with --addr ...:0
    println!(
        "kvlite listening on {} ({} keys loaded from {wal})",
        listener.local_addr().map_or(addr, |a| a.to_string()),
        store.len()
    );

    match server::serve(listener, store) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("server error: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run_cluster(id: u64, peers: &str, clients: &str, data: &str) -> ExitCode {
    let parsed = kvlite::cluster::parse_addrs(peers)
        .and_then(|p| Ok((p, kvlite::cluster::parse_addrs(clients)?)));
    let (peers, clients) = match parsed {
        Ok(v) => v,
        Err(e) => {
            eprintln!("{e}\n\n{USAGE}");
            return ExitCode::FAILURE;
        }
    };
    if !peers.contains_key(&id) || !clients.contains_key(&id) {
        eprintln!("--id {id} must appear in both --peers and --clients\n\n{USAGE}");
        return ExitCode::FAILURE;
    }
    let cfg = kvlite::cluster::ClusterConfig {
        id,
        peers,
        clients: clients.clone(),
        data_dir: data.into(),
        tick: std::time::Duration::from_millis(50),
    };
    let node = match kvlite::cluster::Node::start(cfg) {
        Ok(n) => n,
        Err(e) => {
            eprintln!("could not start node {id}: {e}");
            return ExitCode::FAILURE;
        }
    };
    // Tests read this line to know the node is up.
    println!("kvlite node {id} ready, clients on {}", clients[&id]);
    if let Err(e) = node.serve_clients() {
        eprintln!("client server error: {e}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}
