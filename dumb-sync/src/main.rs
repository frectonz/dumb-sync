use clap::{Parser, Subcommand};
use futures::{
    FutureExt, SinkExt, StreamExt,
    future::{self, poll_fn},
};
use r2d2::Pool;
use r2d2_sqlite::SqliteConnectionManager;
use r2d2_sqlite::rusqlite::types::Value as SqlValue;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::{
    collections::HashMap,
    error::Error,
    sync::Arc,
    task::{Context, Poll},
};
use thiserror::Error;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{
        Mutex,
        mpsc::{self, UnboundedSender, error::SendError},
    },
};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tower::{Layer, Service, ServiceBuilder};

pub type BoxStr = Box<str>;
pub type BoxList<T> = Box<[T]>;

#[derive(Debug, Parser)]
#[command(version, about)]
struct Args {
    #[clap(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Start thw WebSocket server.
    Serve {
        /// Path to the sqlite database file.
        database: BoxStr,

        /// The address to bind to.
        #[arg(short, long, default_value = "127.0.0.1:3030")]
        address: BoxStr,
    },
}

#[tokio::main]
async fn main() -> color_eyre::Result<()> {
    color_eyre::install()?;

    let rust_log = std::env::var("RUST_LOG").unwrap_or_else(|_| "debug".to_owned());
    tracing_subscriber::fmt()
        .with_env_filter(rust_log)
        .with_span_events(tracing_subscriber::fmt::format::FmtSpan::CLOSE)
        .init();

    let Args {
        command: Command::Serve { database, address },
    } = Args::parse();

    let db = SqliteDatabase::new(database).await?;
    let notifier = Notifier::new();

    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            tracing::info!("shutting down gracefully due to CTRL+C signal");
        }
        _ = start(&address, db, notifier) => {
            tracing::error!("server exited");
        }
    }

    Ok(())
}

async fn start(address: &str, db: SqliteDatabase, notifier: Notifier) -> color_eyre::Result<()> {
    use color_eyre::eyre::Context;

    let listener = TcpListener::bind(address)
        .await
        .context("failed to create tcp listener")?;
    tracing::info!("listening on: {}", address);

    loop {
        match listener.accept().await {
            Ok((stream, peer_addr)) => {
                let db = db.clone();
                let notifier = notifier.clone();
                tokio::spawn(async move {
                    tracing::info!("accepting connection to {peer_addr}");
                    accept_connection(stream, db, notifier).await;
                });
            }
            Err(err) => {
                tracing::error!("failed to accept tcp connection: {err}");
            }
        }
    }
}

async fn accept_connection(stream: TcpStream, db: SqliteDatabase, notifier: Notifier) {
    tracing::info!("accepted connection");

    let (mut ws_tx, mut ws_rx) = match tokio_tungstenite::accept_async(stream).await {
        Ok(ws_stream) => {
            tracing::info!("new websocket connection established");
            ws_stream.split()
        }
        Err(err) => {
            tracing::error!("failed to establish websocket connection: {err}");
            return;
        }
    };

    let (tx, rx) = mpsc::unbounded_channel();
    let mut rx = UnboundedReceiverStream::new(rx);

    tokio::spawn(async move {
        while let Some(message) = rx.next().await {
            ws_tx.send(message).await.unwrap_or_else(|err| {
                tracing::error!("websocket send error: {err}");
            });
        }
    });

    notifier.add(tx.clone()).await;

    let svc = ServiceBuilder::new()
        .layer(WebSocketAdapterLayer)
        .service(App::new(db, notifier));

    let svc = Arc::new(Mutex::new(svc));

    while let Some(result) = ws_rx.next().await {
        let tx = tx.clone();

        let request = match result {
            Ok(WsMessage::Text(body)) => body.to_string(),
            Ok(WsMessage::Close(_)) => {
                tracing::warn!("connection is closed");
                break;
            }
            Ok(_) => {
                tracing::warn!("received unsupported websocket message type");

                let error = ErrorResponse::NonTextMessage;
                let msg = WsMessage::text(
                    serde_json::to_string(&error)
                        .expect("failed to serialize error response to json"),
                );

                tx.send(msg)
                    .map_err(|e| tracing::error!("failed to send message to client: {e}"))
                    .unwrap_or_default();
                break;
            }
            Err(err) => {
                tracing::error!("failed to recieve mesage: {err}");
                break;
            }
        };

        let mut locked = svc.lock().await;
        poll_fn(move |ctx| locked.poll_ready(ctx))
            .await
            .unwrap_or_else(|e| tracing::error!("service failed to become ready: {e}"));

        let mut locked = svc.lock().await;
        match locked.call(request).await {
            Ok(msg) => {
                tx.send(msg)
                    .map_err(|e| tracing::error!("failed to send message to client: {e}"))
                    .unwrap_or_default();
            }
            Err(err) => {
                tracing::error!("failed to process message: {err}")
            }
        };
    }
}

#[derive(Clone, Debug)]
pub struct Notifier {
    txes: Arc<Mutex<Vec<UnboundedSender<WsMessage>>>>,
}

impl Notifier {
    pub fn new() -> Self {
        Self {
            txes: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub async fn add(&self, tx: UnboundedSender<WsMessage>) {
        let mut lock = self.txes.lock().await;
        lock.push(tx);
    }

    pub async fn send(&self, resp: ApiResponse) -> Result<(), SendError<WsMessage>> {
        let msg = serde_json::to_string(&resp).expect("failed to serialize response to json");
        let msg = WsMessage::text(msg);

        let lock = self.txes.lock().await;
        tracing::debug!("sending to {} transmitters", lock.len());
        for tx in lock.iter() {
            let msg = msg.clone();
            let _ = tx
                .send(msg)
                .inspect_err(|e| tracing::error!("failed to send message to client: {e}"));
        }

        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct SqliteDatabase {
    pool: Pool<SqliteConnectionManager>,
}

impl SqliteDatabase {
    pub async fn new(db: BoxStr) -> color_eyre::Result<Self> {
        use color_eyre::{eyre, eyre::Context};

        let manager = SqliteConnectionManager::file(db.as_ref());
        let pool = Pool::new(manager).context("failed to create database connection pool")?;

        {
            let pool = pool.clone();
            tokio::task::spawn_blocking(move || {
                let conn = pool.get().context("failed to get a connection from pool")?;
                let count = conn
                    .query_row(
                        r#"
                            SELECT count(*) as count
                            FROM sqlite_master
                            WHERE type = "table"
                            "#,
                        (),
                        |r| r.get::<_, i32>(0),
                    )
                    .context("database connectio verification failed")?;

                tracing::info!("found {count} tables in {db}");

                eyre::Ok(())
            })
            .await
            .context("failed to spawn a tokio task")??;
        }

        Ok(Self { pool })
    }

    async fn list(&self, table: BoxStr) -> Result<BoxList<Row>, r2d2_sqlite::rusqlite::Error> {
        let pool = self.pool.clone();
        tokio::task::spawn_blocking(
            move || -> Result<BoxList<Row>, r2d2_sqlite::rusqlite::Error> {
                let conn = pool.get().expect("failed to get a connection from pool");

                let sql = format!("SELECT * FROM {table}");
                let mut stmt = conn.prepare(&sql)?;

                let column_names: BoxList<BoxStr> =
                    stmt.column_names().into_iter().map(Into::into).collect();

                let rows = stmt
                    .query_map((), |r| {
                        Ok(column_names
                            .iter()
                            .enumerate()
                            .map(|(i, name)| {
                                (
                                    name.clone(),
                                    rusqlite_to_json(
                                        r.get_ref(i).expect("failed to get column value").into(),
                                    ),
                                )
                            })
                            .collect())
                    })?
                    .collect::<Result<BoxList<_>, _>>()?;

                Ok(rows)
            },
        )
        .await
        .expect("failed to spawn a tokio task")
    }

    async fn get(
        &self,
        key: BoxStr,
        table: BoxStr,
        id: JsonValue,
    ) -> Result<Row, r2d2_sqlite::rusqlite::Error> {
        let pool = self.pool.clone();
        tokio::task::spawn_blocking(move || -> Result<Row, r2d2_sqlite::rusqlite::Error> {
            let conn = pool.get().expect("failed to get a connection from pool");

            let sql = format!("SELECT * FROM {table} WHERE {key} = {id}");
            let mut stmt = conn.prepare(&sql)?;

            let column_names: BoxList<BoxStr> =
                stmt.column_names().into_iter().map(Into::into).collect();

            let row = stmt.query_one((), |r| {
                Ok(column_names
                    .iter()
                    .enumerate()
                    .map(|(i, name)| {
                        (
                            name.clone(),
                            rusqlite_to_json(
                                r.get_ref(i).expect("failed to get column value").into(),
                            ),
                        )
                    })
                    .collect())
            })?;

            Ok(row)
        })
        .await
        .expect("failed to spawn a tokio task")
    }

    async fn insert(
        &self,
        table: BoxStr,
        data: InsertData,
    ) -> Result<usize, r2d2_sqlite::rusqlite::Error> {
        let pool = self.pool.clone();

        tokio::task::spawn_blocking(move || -> Result<usize, r2d2_sqlite::rusqlite::Error> {
            let conn = pool.get().expect("failed to get a connection from pool");

            let row: Vec<(BoxStr, String)> = data
                .data
                .into_iter()
                .map(|(column, value)| (column, value.to_string()))
                .collect();

            let column_names = row
                .iter()
                .map(|(x, _)| x.as_ref())
                .collect::<Vec<_>>()
                .join(",");

            let values = row
                .iter()
                .map(|(_, x)| x.as_ref())
                .collect::<Vec<_>>()
                .join(",");

            let sql = format!("INSERT INTO {table} ({column_names}) VALUES ({values})");
            let mut stmt = conn.prepare(&sql)?;

            stmt.execute([])
        })
        .await
        .expect("failed to spawn a tokio task")
    }

    async fn update(
        &self,
        key: BoxStr,
        table: BoxStr,
        data: UpdateData,
    ) -> Result<usize, r2d2_sqlite::rusqlite::Error> {
        let pool = self.pool.clone();

        tokio::task::spawn_blocking(move || -> Result<usize, r2d2_sqlite::rusqlite::Error> {
            let conn = pool.get().expect("failed to get a connection from pool");

            let row = data
                .data
                .into_iter()
                .map(|(column, value)| {
                    let value = value.to_string();
                    format!("{column} = {value}")
                })
                .collect::<Vec<_>>()
                .join(",");

            let id = data.id;

            let sql = format!("UPDATE {table} SET {row} WHERE {key} = {id}");
            let mut stmt = conn.prepare(&sql)?;

            stmt.execute([])
        })
        .await
        .expect("failed to spawn a tokio task")
    }

    async fn delete(
        &self,
        key: BoxStr,
        table: BoxStr,
        data: DeleteData,
    ) -> Result<usize, r2d2_sqlite::rusqlite::Error> {
        let pool = self.pool.clone();

        tokio::task::spawn_blocking(move || -> Result<usize, r2d2_sqlite::rusqlite::Error> {
            let conn = pool.get().expect("failed to get a connection from pool");

            let id = data.id;
            let sql = format!("DELETE FROM {table} WHERE {key} = {id}");
            let mut stmt = conn.prepare(&sql)?;

            stmt.execute([])
        })
        .await
        .expect("failed to spawn a tokio task")
    }
}

pub fn rusqlite_to_json(v: SqlValue) -> JsonValue {
    match v {
        SqlValue::Null => JsonValue::Null,
        SqlValue::Integer(x) => serde_json::json!(x),
        SqlValue::Real(x) => serde_json::json!(x),
        SqlValue::Text(s) => JsonValue::String(s),
        SqlValue::Blob(s) => serde_json::json!(s),
    }
}

pub type Row = HashMap<BoxStr, serde_json::Value>;

#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
#[serde(rename_all = "camelCase")]
pub enum ApiRequest {
    Sync { table: BoxStr },
    Transaction(Transaction),
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Transaction {
    key: BoxStr,
    table: BoxStr,
    transaction_id: BoxStr,
    mutations: BoxList<Mutation>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "type")]
#[serde(rename_all = "camelCase")]
pub enum Mutation {
    Insert(InsertData),
    Update(UpdateData),
    Delete(DeleteData),
}

#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct InsertData {
    id: serde_json::Value,
    data: Row,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct UpdateData {
    id: serde_json::Value,
    data: Row,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct DeleteData {
    id: serde_json::Value,
}

#[derive(Debug, Serialize)]
#[serde(tag = "type")]
#[serde(rename_all = "camelCase")]
pub enum ApiResponse {
    Sync { rows: BoxList<Row> },

    Insert { data: InsertData },
    Update { data: UpdateData },
    Delete { data: DeleteData },

    Transaction { mutations: Vec<Mutation> },

    Ack { transaction_id: BoxStr },
}

#[derive(Debug, Serialize)]
#[serde(tag = "type")]
#[serde(rename_all = "camelCase")]
pub enum ErrorResponse {
    BadRequest { message: BoxStr },
    NonTextMessage,
}

impl ErrorResponse {
    pub const fn bad_request(message: BoxStr) -> Self {
        Self::BadRequest { message }
    }
}

pub struct WebSocketAdapter<S> {
    inner: S,
}

impl<S> WebSocketAdapter<S> {
    pub const fn new(inner: S) -> Self {
        Self { inner }
    }
}

impl<S> Service<String> for WebSocketAdapter<S>
where
    S: Service<ApiRequest>,
    S::Response: Serialize,
    S::Future: Send + 'static,
    S::Error: Error + Serialize + Send + 'static,
{
    type Response = WsMessage;
    type Error = S::Error;
    type Future = future::BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, ctx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(ctx)
    }

    fn call(&mut self, request: String) -> Self::Future {
        let req = serde_json::from_str::<ApiRequest>(&request);

        match req {
            Ok(req) => {
                let api_response = self.inner.call(req);

                api_response.map(|body| Ok(to_message(body))).boxed()
            }
            Err(err) => {
                tracing::error!("failed to decode json request body: {err}");
                let err = ErrorResponse::bad_request("failed to decode request".into());
                let err = serde_json::to_string(&err)
                    .expect("failed to serialize error response to json");
                future::ok(WsMessage::text(err)).boxed()
            }
        }
    }
}

fn to_message<R, E>(body: Result<R, E>) -> WsMessage
where
    R: Serialize,
    E: Serialize + Error,
{
    match body {
        Ok(resp) => {
            let resp = serde_json::to_string(&resp).expect("failed to serialize response to json");
            WsMessage::text(resp)
        }

        Err(err) => {
            tracing::error!("error occured while processing request: {err}");
            let err =
                serde_json::to_string(&err).expect("failed to serialize error response to json");
            WsMessage::text(err)
        }
    }
}

pub struct WebSocketAdapterLayer;

impl<S> Layer<S> for WebSocketAdapterLayer {
    type Service = WebSocketAdapter<S>;

    fn layer(&self, inner: S) -> Self::Service {
        WebSocketAdapter::new(inner)
    }
}

pub struct App {
    db: SqliteDatabase,
    notifier: Notifier,
}

impl App {
    pub const fn new(db: SqliteDatabase, notifier: Notifier) -> Self {
        Self { db, notifier }
    }
}

#[derive(Debug, Error, Serialize)]
#[serde(tag = "type")]
pub enum AppError {
    #[error("database operation failed: {error}")]
    DatabaseError {
        #[from]
        #[serde(skip)]
        error: r2d2_sqlite::rusqlite::Error,
    },
    #[error("send notification failed: {error}")]
    NotifyError {
        #[from]
        #[serde(skip)]
        error: SendError<WsMessage>,
    },
}

impl Service<ApiRequest> for App {
    type Error = AppError;
    type Response = ApiResponse;
    type Future = future::BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: ApiRequest) -> Self::Future {
        let db = self.db.clone();
        let notifier = self.notifier.clone();

        match request {
            ApiRequest::Sync { table } => Box::pin(async move { handle_sync(db, table).await }),
            ApiRequest::Transaction(transaction) => {
                Box::pin(async move { handle_transaction(db, notifier, transaction).await })
            }
        }
    }
}

async fn handle_sync(db: SqliteDatabase, table: BoxStr) -> Result<ApiResponse, AppError> {
    let rows = db.list(table).await?;
    Ok(ApiResponse::Sync { rows })
}

async fn handle_transaction(
    db: SqliteDatabase,
    notifier: Notifier,
    transaction: Transaction,
) -> Result<ApiResponse, AppError> {
    let mut mutations: Vec<Mutation> = Vec::with_capacity(transaction.mutations.len());

    for mutation in transaction.mutations {
        let key = transaction.key.clone();
        let table = transaction.table.clone();
        match mutation {
            Mutation::Insert(data) => {
                db.insert(table.clone(), data.clone()).await?;

                let actual = db.get(key, table, data.id.clone()).await?;
                mutations.push(Mutation::Insert(InsertData {
                    id: data.id.clone(),
                    data: actual,
                }));

                notifier.send(ApiResponse::Insert { data }).await?;
            }
            Mutation::Update(data) => {
                db.update(key.clone(), table.clone(), data.clone()).await?;

                let actual = db.get(key, table, data.id.clone()).await?;
                mutations.push(Mutation::Update(UpdateData {
                    id: data.id.clone(),
                    data: actual,
                }));

                notifier.send(ApiResponse::Update { data }).await?;
            }
            Mutation::Delete(data) => {
                db.delete(key, table, data.clone()).await?;

                mutations.push(Mutation::Delete(DeleteData {
                    id: data.id.clone(),
                }));

                notifier.send(ApiResponse::Delete { data }).await?;
            }
        };
    }

    notifier
        .send(ApiResponse::Transaction { mutations })
        .await?;

    Ok(ApiResponse::Ack {
        transaction_id: transaction.transaction_id,
    })
}
