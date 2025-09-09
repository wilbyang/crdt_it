use clap::{Parser, Subcommand};
use crdts::{CmRDT, CvRDT, GCounter, Orswot};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, RwLock};
use uuid::Uuid;

type ActorId = String;
type NodeId = String;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CrdtMessage {
    // GCounter messages
    GCounterIncrement { actor: ActorId, value: u64 },
    GCounterState { state: Vec<u8> }, // Serialized GCounter
    
    // Orswot messages
    OrswotAdd { element: String, actor: ActorId },
    OrswotRemove { element: String },
    OrswotState { state: Vec<u8> }, // Serialized Orswot
    
    // Network control
    RequestSync,
    Ping,
    Pong,
}

#[derive(Debug, Clone)]
pub struct CrdtNode {
    node_id: NodeId,
    actor_id: ActorId,
    gcounter: Arc<Mutex<GCounter<String>>>,
    orswot: Arc<Mutex<Orswot<String, String>>>,
    peers: Arc<RwLock<HashMap<NodeId, SocketAddr>>>,
    listener_addr: SocketAddr,
}

impl CrdtNode {
    pub fn new(node_id: NodeId, listener_addr: SocketAddr) -> Self {
        let actor_id = format!("{}_{}", node_id, Uuid::new_v4().to_string()[..8].to_string());
        
        Self {
            node_id,
            actor_id,
            gcounter: Arc::new(Mutex::new(GCounter::new())),
            orswot: Arc::new(Mutex::new(Orswot::new())),
            peers: Arc::new(RwLock::new(HashMap::new())),
            listener_addr,
        }
    }

    pub async fn start_server(&self) -> Result<(), Box<dyn std::error::Error>> {
        let listener = TcpListener::bind(self.listener_addr).await?;
        println!("Node {} listening on {}", self.node_id, self.listener_addr);

        loop {
            let (socket, addr) = listener.accept().await?;
            println!("New connection from {}", addr);
            
            let node = self.clone();
            tokio::spawn(async move {
                if let Err(e) = node.handle_connection(socket).await {
                    eprintln!("Error handling connection: {}", e);
                }
            });
        }
    }

    async fn handle_connection(&self, mut socket: TcpStream) -> Result<(), Box<dyn std::error::Error>> {
        let (reader, mut writer) = socket.split();
        let mut reader = BufReader::new(reader);
        let mut line = String::new();

        while reader.read_line(&mut line).await? > 0 {
            if let Ok(message) = serde_json::from_str::<CrdtMessage>(&line.trim()) {
                let response = self.handle_message(message).await;
                
                if let Some(response_msg) = response {
                    let response_json = serde_json::to_string(&response_msg)?;
                    writer.write_all(format!("{}\n", response_json).as_bytes()).await?;
                }
            }
            line.clear();
        }

        Ok(())
    }

    async fn handle_message(&self, message: CrdtMessage) -> Option<CrdtMessage> {
        match message {
            CrdtMessage::GCounterIncrement { actor, value } => {
                let mut counter = self.gcounter.lock().await;
                for _ in 0..value {
                    let dot = counter.inc(actor.clone());
                    counter.apply(dot);
                }
                println!("Node {}: Incremented GCounter by {} for actor {}", self.node_id, value, actor);
                None
            }
            
            CrdtMessage::GCounterState { state } => {
                if let Ok(incoming_counter) = bincode::deserialize::<GCounter<String>>(&state) {
                    let mut counter = self.gcounter.lock().await;
                    counter.merge(incoming_counter);
                    println!("Node {}: Merged GCounter state", self.node_id);
                }
                None
            }
            
            CrdtMessage::OrswotAdd { element, actor } => {
                let mut set = self.orswot.lock().await;
                let add_ctx = set.read_ctx().derive_add_ctx(actor.clone());
                let op = set.add(element.clone(), add_ctx);
                set.apply(op);
                println!("Node {}: Added '{}' to Orswot by actor {}", self.node_id, element, actor);
                None
            }
            
            CrdtMessage::OrswotRemove { element } => {
                let mut set = self.orswot.lock().await;
                let rm_ctx = set.read_ctx().derive_rm_ctx();
                let op = set.rm(element.clone(), rm_ctx);
                set.apply(op);
                println!("Node {}: Removed '{}' from Orswot", self.node_id, element);
                None
            }
            
            CrdtMessage::OrswotState { state } => {
                if let Ok(incoming_set) = bincode::deserialize::<Orswot<String, String>>(&state) {
                    let mut set = self.orswot.lock().await;
                    set.merge(incoming_set);
                    println!("Node {}: Merged Orswot state", self.node_id);
                }
                None
            }
            
            CrdtMessage::RequestSync => {
                // Send current state back
                let counter = self.gcounter.lock().await;
                let set = self.orswot.lock().await;
                
                // For simplicity, we'll just send back a pong
                // In a real implementation, you'd send the actual states
                Some(CrdtMessage::Pong)
            }
            
            CrdtMessage::Ping => {
                Some(CrdtMessage::Pong)
            }
            
            CrdtMessage::Pong => {
                println!("Node {}: Received pong", self.node_id);
                None
            }
        }
    }

    pub async fn connect_to_peer(&self, peer_addr: SocketAddr, peer_id: NodeId) -> Result<(), Box<dyn std::error::Error>> {
        let mut peers = self.peers.write().await;
        peers.insert(peer_id.clone(), peer_addr);
        println!("Node {}: Added peer {} at {}", self.node_id, peer_id, peer_addr);
        Ok(())
    }

    pub async fn send_to_peer(&self, peer_id: &str, message: CrdtMessage) -> Result<(), Box<dyn std::error::Error>> {
        let peers = self.peers.read().await;
        if let Some(&peer_addr) = peers.get(peer_id) {
            let mut stream = TcpStream::connect(peer_addr).await?;
            let message_json = serde_json::to_string(&message)?;
            stream.write_all(format!("{}\n", message_json).as_bytes()).await?;
        }
        Ok(())
    }

    pub async fn broadcast_to_peers(&self, message: CrdtMessage) -> Result<(), Box<dyn std::error::Error>> {
        let peers = self.peers.read().await;
        for (peer_id, &peer_addr) in peers.iter() {
            if let Ok(mut stream) = TcpStream::connect(peer_addr).await {
                let message_json = serde_json::to_string(&message)?;
                let _ = stream.write_all(format!("{}\n", message_json).as_bytes()).await;
                println!("Node {}: Sent message to peer {}", self.node_id, peer_id);
            }
        }
        Ok(())
    }

    pub async fn increment_counter(&self, value: u64) -> Result<(), Box<dyn std::error::Error>> {
        // Update local counter
        let mut counter = self.gcounter.lock().await;
        for _ in 0..value {
            let dot = counter.inc(self.actor_id.clone());
            counter.apply(dot);
        }
        drop(counter);

        // Broadcast to peers
        let message = CrdtMessage::GCounterIncrement {
            actor: self.actor_id.clone(),
            value,
        };
        self.broadcast_to_peers(message).await?;

        println!("Node {}: Incremented counter by {} and broadcasted", self.node_id, value);
        Ok(())
    }

    pub async fn add_to_set(&self, element: String) -> Result<(), Box<dyn std::error::Error>> {
        // Update local set
        let mut set = self.orswot.lock().await;
        let add_ctx = set.read_ctx().derive_add_ctx(self.actor_id.clone());
        let op = set.add(element.clone(), add_ctx);
        set.apply(op);
        drop(set);

        // Broadcast to peers
        let message = CrdtMessage::OrswotAdd {
            element: element.clone(),
            actor: self.actor_id.clone(),
        };
        self.broadcast_to_peers(message).await?;

        println!("Node {}: Added '{}' to set and broadcasted", self.node_id, element);
        Ok(())
    }

    pub async fn remove_from_set(&self, element: String) -> Result<(), Box<dyn std::error::Error>> {
        // Update local set
        let mut set = self.orswot.lock().await;
        let rm_ctx = set.read_ctx().derive_rm_ctx();
        let op = set.rm(element.clone(), rm_ctx);
        set.apply(op);
        drop(set);

        // Broadcast to peers
        let message = CrdtMessage::OrswotRemove {
            element: element.clone(),
        };
        self.broadcast_to_peers(message).await?;

        println!("Node {}: Removed '{}' from set and broadcasted", self.node_id, element);
        Ok(())
    }

    pub async fn print_state(&self) {
        let counter = self.gcounter.lock().await;
        let set = self.orswot.lock().await;
        
        println!("=== Node {} State ===", self.node_id);
        println!("Actor ID: {}", self.actor_id);
        println!("GCounter value: {}", counter.read());
        println!("Orswot elements: {:?}", set.read().val.iter().collect::<Vec<_>>());
        
        let peers = self.peers.read().await;
        println!("Connected peers: {:?}", peers.keys().collect::<Vec<_>>());
        println!("====================");
    }
}

#[derive(Parser)]
#[command(name = "crdt_it")]
#[command(about = "A networked CRDT implementation")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Start a CRDT node
    Node {
        /// Node identifier
        #[arg(short, long)]
        id: String,
        /// Listen port
        #[arg(short, long, default_value = "8080")]
        port: u16,
        /// Connect to peer (format: id:host:port)
        #[arg(long)]
        peer: Vec<String>,
    },
    /// Run the original demo (simulation)
    Demo,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Node { id, port, peer } => {
            let addr = SocketAddr::from(([127, 0, 0, 1], port));
            let node = CrdtNode::new(id.clone(), addr);

            // Connect to peers
            for peer_str in peer {
                let parts: Vec<&str> = peer_str.split(':').collect();
                if parts.len() == 3 {
                    let peer_id = parts[0].to_string();
                    let _peer_host = parts[1];
                    let peer_port: u16 = parts[2].parse()?;
                    let peer_addr = SocketAddr::from(([127, 0, 0, 1], peer_port));
                    
                    node.connect_to_peer(peer_addr, peer_id).await?;
                }
            }

            // Start interactive mode
            let node_clone = node.clone();
            tokio::spawn(async move {
                if let Err(e) = node_clone.start_server().await {
                    eprintln!("Server error: {}", e);
                }
            });

            // Interactive CLI
            println!("Node {} started. Available commands:", id);
            println!("  inc <value>     - increment counter");
            println!("  add <element>   - add element to set");
            println!("  rm <element>    - remove element from set");
            println!("  state           - show current state");
            println!("  quit            - exit");

            let stdin = tokio::io::stdin();
            let reader = BufReader::new(stdin);
            let mut lines = reader.lines();

            while let Some(line) = lines.next_line().await? {
                let parts: Vec<&str> = line.trim().split_whitespace().collect();
                
                match parts.as_slice() {
                    ["inc", value] => {
                        if let Ok(val) = value.parse::<u64>() {
                            node.increment_counter(val).await?;
                        }
                    }
                    ["add", element] => {
                        node.add_to_set(element.to_string()).await?;
                    }
                    ["rm", element] => {
                        node.remove_from_set(element.to_string()).await?;
                    }
                    ["state"] => {
                        node.print_state().await;
                    }
                    ["quit"] => {
                        break;
                    }
                    _ => {
                        println!("Unknown command. Available: inc <value>, add <element>, rm <element>, state, quit");
                    }
                }
            }
        }

        Commands::Demo => {
            demo_gcounter();
            println!();
            demo_orswot();
        }
    }

    Ok(())
}

fn demo_gcounter() {
    let actor_a = "A".to_string();
    let actor_b = "B".to_string();

    let mut a = GCounter::new();
    let mut b = GCounter::new();

    // Inc returns a Dot, which we need to apply
    let dot_a1 = a.inc(actor_a.clone());
    a.apply(dot_a1);
    let dot_a2 = a.inc(actor_a.clone());
    a.apply(dot_a2);
    let dot_a3 = a.inc(actor_a.clone());
    a.apply(dot_a3);

    let dot_b1 = b.inc(actor_b.clone());
    b.apply(dot_b1);
    let dot_b2 = b.inc(actor_b.clone());
    b.apply(dot_b2);
    let dot_b3 = b.inc(actor_b.clone());
    b.apply(dot_b3);
    let dot_b4 = b.inc(actor_b.clone());
    b.apply(dot_b4);
    let dot_b5 = b.inc(actor_b.clone());
    b.apply(dot_b5);

    // 交换状态并合并（模拟网络同步）
    let mut merged_ab = a.clone();
    merged_ab.merge(b.clone());
    let mut merged_ba = b.clone();
    merged_ba.merge(a.clone());

    println!("== GCounter Demo ==");
    println!("GCounter A value: {}", a.read());
    println!("GCounter B value: {}", b.read());
    println!("Merged (A then B): {}", merged_ab.read());
    println!("Merged (B then A): {}", merged_ba.read());
}

fn demo_orswot() {
    let actor_a = "A".to_string();
    let actor_b = "B".to_string();

    let mut set_a: Orswot<String, String> = Orswot::new();
    let mut set_b: Orswot<String, String> = Orswot::new();

    let add_a = set_a.add("apple".to_string(), set_a.read_ctx().derive_add_ctx(actor_a.clone()));
    let add_b = set_b.add("banana".to_string(), set_b.read_ctx().derive_add_ctx(actor_b.clone()));
    let add_a2 = set_a.add("orange".to_string(), set_a.read_ctx().derive_add_ctx(actor_a.clone()));

    // A 删除一个自己加的元素
    let rm_orange = set_a.rm("orange".to_string(), set_a.read_ctx().derive_rm_ctx());

    // 传播操作：这里直接合并副本
    set_b.apply(add_a);
    set_b.apply(add_a2);
    set_b.apply(rm_orange.clone());

    set_a.apply(add_b);

    // 再次双向合并，确保收敛
    let mut merged1 = set_a.clone();
    merged1.merge(set_b.clone());
    let mut merged2 = set_b.clone();
    merged2.merge(set_a.clone());

    println!("== ORSWOT Set Demo ==");
    println!("Set A: {:?}", set_a.read().val.iter().collect::<Vec<_>>());
    println!("Set B: {:?}", set_b.read().val.iter().collect::<Vec<_>>());
    println!("Merged1: {:?}", merged1.read().val.iter().collect::<Vec<_>>());
    println!("Merged2: {:?}", merged2.read().val.iter().collect::<Vec<_>>());
}