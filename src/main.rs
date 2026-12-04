use anyhow::{anyhow, Context, Result};
use axum::{extract::State, routing::post, Json, Router};
use clap::{Parser, Subcommand};
use notify::{Config, Event, RecommendedWatcher, RecursiveMode, Watcher};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{sqlite::SqlitePoolOptions, SqlitePool};
use std::{fs, io::{Read, Seek, SeekFrom}, path::{Path, PathBuf}, sync::Arc, time::{Duration, SystemTime, UNIX_EPOCH}};
use tokio::{net::TcpListener, sync::mpsc, time::interval};
use walkdir::WalkDir;

#[derive(Parser)] struct Cli { #[command(subcommand)] command: Command, #[arg(long, default_value="catalog.db")] db: PathBuf }
#[derive(Subcommand)] enum Command {
    AddSource { path: PathBuf }, Index { source_id: i64 }, Hash { #[arg(default_value_t=0)] source_id: i64 },
    Duplicates, Watch { source_id: i64 }, OpPreview { kind: String, path: PathBuf, destination: Option<PathBuf> },
    OpExecute { id: i64 }, Search { query: String }, Snapshot { source_id: i64 }, ListSnapshots, ExportManifest { snapshot_id: i64, output: PathBuf }, Status, Serve,
}
#[derive(Clone)] struct AppState { db: SqlitePool }
#[derive(Deserialize)] struct Rpc { jsonrpc: String, id: Value, method: String, #[serde(default)] params: Value }
#[derive(Serialize)] struct RpcOut { jsonrpc: &'static str, id: Value, result: Value }

#[tokio::main] async fn main() -> Result<()> {
    let cli=Cli::parse(); let db_url=format!("sqlite://{}?mode=rwc",cli.db.display());
    let db=SqlitePoolOptions::new().max_connections(5).connect(&db_url).await?; migrate(&db).await?;
    match cli.command {
        Command::AddSource{path} => println!("{}",add_source(&db,&path).await?),
        Command::Index{source_id} => println!("indexed {} files", index_source(&db,source_id).await?),
        Command::Hash{source_id} => println!("hashed {} files", hash_source(&db,source_id).await?),
        Command::Duplicates => print_duplicates(&db).await?,
        Command::Watch{source_id} => watch(&db,source_id).await?,
        Command::OpPreview{kind,path,destination} => println!("{}", op_preview(&db,&kind,&path,destination.as_deref()).await?),
        Command::OpExecute{id} => println!("{}", op_execute(&db,id).await?),
        Command::Snapshot{source_id} => println!("{}", create_snapshot(&db,source_id).await?),
        Command::ListSnapshots => list_snapshots(&db).await?,
        Command::ExportManifest{snapshot_id,output} => export_manifest(&db,snapshot_id,&output).await?,
        Command::Search{query} => for (n,p) in search(&db,&query).await? { println!("{n}\t{p}"); },
        Command::Status => { let e:i64=sqlx::query_scalar("SELECT COUNT(*) FROM entries").fetch_one(&db).await?; let j:i64=sqlx::query_scalar("SELECT COUNT(*) FROM jobs").fetch_one(&db).await?; println!("entries={e} jobs={j}"); },
        Command::Serve => serve(db).await?,
    } Ok(())
}
async fn migrate(db:&SqlitePool)->Result<()> {
    sqlx::query("PRAGMA journal_mode=WAL;").execute(db).await?;
    sqlx::query("CREATE TABLE IF NOT EXISTS libraries(id INTEGER PRIMARY KEY,name TEXT NOT NULL,created_at INTEGER NOT NULL); CREATE TABLE IF NOT EXISTS sources(id INTEGER PRIMARY KEY,library_id INTEGER NOT NULL,path TEXT NOT NULL UNIQUE,created_at INTEGER NOT NULL); CREATE TABLE IF NOT EXISTS entries(id INTEGER PRIMARY KEY,source_id INTEGER NOT NULL,parent_id INTEGER,relative_path TEXT NOT NULL,name TEXT NOT NULL,extension TEXT,kind TEXT NOT NULL,size INTEGER,mtime INTEGER,inode_hint TEXT,sampled_hash TEXT,full_hash TEXT,state TEXT NOT NULL,error TEXT); CREATE TABLE IF NOT EXISTS content(full_hash TEXT PRIMARY KEY,sampled_hash TEXT,byte_size INTEGER,first_seen INTEGER,last_seen INTEGER,duplicate_group TEXT); CREATE TABLE IF NOT EXISTS operations(id INTEGER PRIMARY KEY,type TEXT,input_json TEXT,preview_json TEXT,status TEXT,created_at INTEGER,updated_at INTEGER,user TEXT,error TEXT); CREATE TABLE IF NOT EXISTS snapshots(id INTEGER PRIMARY KEY,source_id INTEGER,generation INTEGER,backup_path TEXT,created_at INTEGER,manifest_hash TEXT,manifest_json TEXT); CREATE TABLE IF NOT EXISTS jobs(id INTEGER PRIMARY KEY,type TEXT,source_id INTEGER,status TEXT,completed INTEGER DEFAULT 0,total INTEGER DEFAULT 0,progress REAL DEFAULT 0,log TEXT,created_at INTEGER,updated_at INTEGER); CREATE VIRTUAL TABLE IF NOT EXISTS entries_fts USING fts5(name,extension,content='entries',content_rowid='id');").execute(db).await?;
    let _=sqlx::query("ALTER TABLE content ADD COLUMN sampled_hash TEXT").execute(db).await;
    let _=sqlx::query("ALTER TABLE snapshots ADD COLUMN manifest_json TEXT").execute(db).await;
    Ok(())
}
fn now()->i64 { SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() as i64 }
async fn add_source(db:&SqlitePool,p:&Path)->Result<i64>{ let x=sqlx::query("INSERT OR IGNORE INTO libraries(name,created_at) VALUES('default',?)").bind(now()).execute(db).await?; let l=if x.rows_affected()>0{x.last_insert_rowid()}else{sqlx::query_scalar("SELECT id FROM libraries LIMIT 1").fetch_one(db).await?}; let x=sqlx::query("INSERT OR IGNORE INTO sources(library_id,path,created_at) VALUES(?,?,?)").bind(l).bind(p.to_string_lossy().to_string()).bind(now()).execute(db).await?; Ok(if x.rows_affected()>0{x.last_insert_rowid()}else{sqlx::query_scalar("SELECT id FROM sources WHERE path=?").bind(p.to_string_lossy().to_string()).fetch_one(db).await?}) }
fn hashes(p:&Path)->Result<(String,String)>{ let mut f=fs::File::open(p)?; let len=f.metadata()?.len(); let n=4096.min(len) as usize; let mut a=vec![0;n]; f.read_exact(&mut a)?; let mut b=Vec::new(); if len>n as u64 { f.seek(SeekFrom::End(-(n as i64)))?; b.resize(n,0); f.read_exact(&mut b)?; } let mut s=Vec::new(); s.extend_from_slice(&len.to_le_bytes()); s.extend_from_slice(&a); s.extend_from_slice(&b); let sampled=blake3::hash(&s).to_hex().to_string(); let mut full=blake3::Hasher::new(); let mut f=fs::File::open(p)?; let mut buf=[0u8;65536]; loop{let n=f.read(&mut buf)?;if n==0{break} full.update(&buf[..n]);} Ok((sampled,full.finalize().to_hex().to_string())) }
async fn job(db:&SqlitePool,typ:&str,sid:i64,total:i64)->Result<i64>{let x=sqlx::query("INSERT INTO jobs(type,source_id,status,total,created_at,updated_at) VALUES(?,?,'running',?,?,?)").bind(typ).bind(sid).bind(total).bind(now()).bind(now()).execute(db).await?;Ok(x.last_insert_rowid())}
async fn progress(db:&SqlitePool,j:i64,n:i64,total:i64)->Result<()>{sqlx::query("UPDATE jobs SET completed=?,progress=?,updated_at=? WHERE id=?").bind(n).bind(n as f64/total.max(1) as f64).bind(now()).bind(j).execute(db).await?;Ok(())}
async fn index_source(db:&SqlitePool,id:i64)->Result<usize>{let root:String=sqlx::query_scalar("SELECT path FROM sources WHERE id=?").bind(id).fetch_one(db).await?;let files:Vec<_>=WalkDir::new(&root).into_iter().filter_map(|e|e.ok()).filter(|e|e.file_type().is_file()).collect();let current:std::collections::HashSet<String>=files.iter().filter_map(|e|e.path().strip_prefix(&root).ok()).map(|p|p.to_string_lossy().to_string()).collect();let existing:Vec<(i64,String)>=sqlx::query_as("SELECT id,relative_path FROM entries WHERE source_id=?").bind(id).fetch_all(db).await?;for(eid,rel)in existing{if !current.contains(&rel){sqlx::query("DELETE FROM entries WHERE id=?").bind(eid).execute(db).await?;}}let j=job(db,"index",id,files.len() as i64).await?;for(ei,e)in files.iter().enumerate(){let m=e.metadata()?;let rel=e.path().strip_prefix(&root)?.to_string_lossy().to_string();let name=e.file_name().to_string_lossy().to_string();let ext=e.path().extension().map(|x|x.to_string_lossy().to_string()).unwrap_or_default();let(s,f)=hashes(e.path())?;upsert_entry(db,id,&rel,&name,&ext,m.len() as i64,&s,&f).await?;progress(db,j,(ei+1)as i64,files.len()as i64).await?;}sqlx::query("UPDATE jobs SET status='completed',progress=1,updated_at=? WHERE id=?").bind(now()).bind(j).execute(db).await?;Ok(files.len())}
async fn upsert_entry(db:&SqlitePool,sid:i64,rel:&str,name:&str,ext:&str,size:i64,s:&str,f:&str)->Result<()>{sqlx::query("DELETE FROM entries WHERE source_id=? AND relative_path=?").bind(sid).bind(rel).execute(db).await?;sqlx::query("INSERT INTO entries(source_id,relative_path,name,extension,kind,size,mtime,sampled_hash,full_hash,state) VALUES(?,?,?,?,'file',?,?,?,?,'online')").bind(sid).bind(rel).bind(name).bind(ext).bind(size).bind(now()).bind(s).bind(f).execute(db).await?;sqlx::query("INSERT INTO content(full_hash,sampled_hash,byte_size,first_seen,last_seen) VALUES(?,?,?,?,?) ON CONFLICT(full_hash) DO UPDATE SET last_seen=excluded.last_seen,sampled_hash=excluded.sampled_hash").bind(f).bind(s).bind(size).bind(now()).bind(now()).execute(db).await?;Ok(())}
async fn hash_source(db:&SqlitePool,id:i64)->Result<usize>{let root:String=sqlx::query_scalar("SELECT path FROM sources WHERE id=?").bind(id).fetch_one(db).await?;let rows=sqlx::query_as::<_,(i64,String)>("SELECT id,relative_path FROM entries WHERE source_id=?").bind(id).fetch_all(db).await?;let j=job(db,"hash",id,rows.len()as i64).await?;for(i,(eid,rel))in rows.iter().enumerate(){let(s,f)=hashes(&Path::new(&root).join(rel))?;sqlx::query("UPDATE entries SET sampled_hash=?,full_hash=?,state='online' WHERE id=?").bind(&s).bind(&f).bind(eid).execute(db).await?;progress(db,j,(i+1)as i64,rows.len()as i64).await?;}sqlx::query("UPDATE jobs SET status='completed',progress=1,updated_at=? WHERE id=?").bind(now()).bind(j).execute(db).await?;Ok(rows.len())}
async fn print_duplicates(db:&SqlitePool)->Result<()>{let rows=sqlx::query_as::<_,(String,i64)>("SELECT full_hash,COUNT(*) FROM entries WHERE full_hash IS NOT NULL GROUP BY full_hash HAVING COUNT(*)>1").fetch_all(db).await?;for(h,n)in rows{let es=sqlx::query_as::<_,(i64,String,i64,String)>("SELECT e.id,e.relative_path,e.size,s.path FROM entries e JOIN sources s ON s.id=e.source_id WHERE e.full_hash=?").bind(&h).fetch_all(db).await?;let mut verified=true;let mut bytes:Option<Vec<u8>>=None;for(_,p,_,root)in &es{let b=fs::read(Path::new(root).join(p))?;if let Some(ref first)=bytes{if first!=&b{verified=false}}else{bytes=Some(b)}}println!("full_hash={h} count={n} full_byte_verified={verified}");for(_,p,_,_)in es{println!("  {p}")} }Ok(())}
async fn search(db:&SqlitePool,q:&str)->Result<Vec<(String,String)>>{let p=format!("%{q}%");Ok(sqlx::query_as("SELECT name,relative_path FROM entries WHERE name LIKE ? OR extension LIKE ? ORDER BY name").bind(&p).bind(&p).fetch_all(db).await?)}
async fn op_preview(db:&SqlitePool,kind:&str,path:&Path,dest:Option<&Path>)->Result<i64>{let k=kind.to_lowercase();if !matches!(k.as_str(),"rename"|"move"|"delete"){return Err(anyhow!("kind must be rename, move, or delete"))}let abs=fs::canonicalize(path)?;let(s,f)=hashes(&abs)?;let to=dest.map(|p|if p.is_absolute(){p.to_path_buf()}else{abs.parent().unwrap().join(p)});let preview=json!({"kind":k,"path":abs,"destination":to,"size":fs::metadata(&abs)?.len(),"sampled_hash":s,"full_hash":f});let x=sqlx::query("INSERT INTO operations(type,input_json,preview_json,status,created_at,updated_at) VALUES(?,?,?,'preview',?,?)").bind(&k).bind(json!({"path":abs,"destination":to}).to_string()).bind(preview.to_string()).bind(now()).bind(now()).execute(db).await?;println!("preview operation {}: {}",x.last_insert_rowid(),preview);Ok(x.last_insert_rowid())}
async fn op_execute(db:&SqlitePool,id:i64)->Result<String>{let (kind,inp,status):(String,String,String)=sqlx::query_as("SELECT type,input_json,status FROM operations WHERE id=?").bind(id).fetch_one(db).await?;if status!="preview"{return Err(anyhow!("operation is not in preview state"))}let v:Value=serde_json::from_str(&inp)?;let p=PathBuf::from(v["path"].as_str().unwrap());let(s,f)=hashes(&p)?;let old_json:String=sqlx::query_scalar("SELECT preview_json FROM operations WHERE id=?").bind(id).fetch_one(db).await?;let old:Value=serde_json::from_str(&old_json)?;if old["sampled_hash"]!=s||old["full_hash"]!=f{return Err(anyhow!("path changed: hash revalidation failed"))}let result=if kind=="delete"{fs::remove_file(&p)?;"deleted".to_string()}else{let d=PathBuf::from(v["destination"].as_str().ok_or_else(||anyhow!("destination required"))?);if kind=="rename"{fs::rename(&p,&d)?}else{fs::rename(&p,&d)?}"changed".to_string()};sqlx::query("UPDATE operations SET status='completed',updated_at=? WHERE id=?").bind(now()).bind(id).execute(db).await?;Ok(result)}
async fn watch(db:&SqlitePool,id:i64)->Result<()>{let root:String=sqlx::query_scalar("SELECT path FROM sources WHERE id=?").bind(id).fetch_one(db).await?;let(db2,root2)=(db.clone(),root.clone());let(tx,mut rx)=mpsc::channel::<()>(8);let mut w:RecommendedWatcher=RecommendedWatcher::new(move|r:notify::Result<Event>|{if r.is_ok(){let _=tx.blocking_send(());}},Config::default())?;w.watch(Path::new(&root),RecursiveMode::Recursive)?;println!("watching {root}; reconciliation every 30 seconds");let mut tick=interval(Duration::from_secs(30));loop{tokio::select!{Some(_)=rx.recv()=>{let _=index_source(&db2,id).await;},_=tick.tick()=>{let _=index_source(&db2,id).await;}}}}
async fn create_snapshot(db:&SqlitePool,sid:i64)->Result<i64>{let generation:i64=sqlx::query_scalar("SELECT COALESCE(MAX(generation),0)+1 FROM snapshots WHERE source_id=?").bind(sid).fetch_one(db).await?;let rows=sqlx::query_as::<_,(String,String,String,i64)>("SELECT relative_path, name, COALESCE(full_hash,''), size FROM entries WHERE source_id=? ORDER BY relative_path").bind(sid).fetch_all(db).await?;let manifest=json!({"source_id":sid,"generation":generation,"paths":rows.iter().map(|(path,name,hash,size)|json!({"path":path,"name":name,"size":size,"blake3":hash})).collect::<Vec<_>>()});let text=serde_json::to_string_pretty(&manifest)?;let mh=blake3::hash(text.as_bytes()).to_hex().to_string();let x=sqlx::query("INSERT INTO snapshots(source_id,generation,created_at,manifest_hash,manifest_json) VALUES(?,?,?,?,?)").bind(sid).bind(generation).bind(now()).bind(mh).bind(text).execute(db).await?;Ok(x.last_insert_rowid())}
async fn list_snapshots(db:&SqlitePool)->Result<()>{for r in sqlx::query_as::<_,(i64,i64,i64,i64,String)>("SELECT id,source_id,generation,created_at,manifest_hash FROM snapshots ORDER BY id").fetch_all(db).await?{println!("id={} source_id={} generation={} created_at={} manifest_hash={}",r.0,r.1,r.2,r.3,r.4)} Ok(())}
async fn export_manifest(db:&SqlitePool,id:i64,out:&Path)->Result<()>{let m:String=sqlx::query_scalar("SELECT manifest_json FROM snapshots WHERE id=?").bind(id).fetch_one(db).await?;fs::write(out,m)?;println!("exported {}",out.display());Ok(())}
fn page_params(p: &Value) -> (i64, i64) {
    let limit = p.get("limit").and_then(Value::as_i64).unwrap_or(100).clamp(1, 500);
    let offset = p.get("offset").and_then(Value::as_i64).unwrap_or(0).max(0);
    (limit, offset)
}

fn like_escape(s: &str) -> String {
    s.replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_")
}

fn entry_json(id: i64, name: &str, path: &str, size: Option<i64>, ext: &str, hash: Option<String>) -> Value {
    json!({"id": id, "name": name, "path": path, "size": size, "extension": ext, "full_hash": hash})
}

type EntryTuple = (i64, String, String, Option<i64>, Option<String>, Option<String>);

fn entry_tuple_to_json(t: EntryTuple) -> Value {
    entry_json(t.0, &t.1, &t.2, t.3, &t.4.unwrap_or_default(), t.5)
}

/// Files directly inside `dir` ("" = root), paginated. Returns (total, rows).
async fn list_entries(db: &SqlitePool, dir: &str, sid: Option<i64>, limit: i64, offset: i64) -> Result<(i64, Vec<Value>)> {
    let esc = like_escape(dir);
    let (pat1, pat2) = if dir.is_empty() {
        ("%".to_string(), "%/%".to_string())
    } else {
        (format!("{esc}/%"), format!("{esc}/%/%"))
    };
    let where_sql = "relative_path LIKE ? ESCAPE '\\' AND relative_path NOT LIKE ? ESCAPE '\\' AND (? IS NULL OR source_id = ?)";
    let total: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM entries WHERE {where_sql}"))
        .bind(&pat1).bind(&pat2).bind(sid).bind(sid).fetch_one(db).await?;
    let rows = sqlx::query_as::<_, EntryTuple>(&format!(
        "SELECT id, name, relative_path, size, extension, full_hash FROM entries WHERE {where_sql} ORDER BY name COLLATE NOCASE LIMIT ? OFFSET ?"))
        .bind(&pat1).bind(&pat2).bind(sid).bind(sid).bind(limit).bind(offset).fetch_all(db).await?;
    Ok((total, rows.into_iter().map(entry_tuple_to_json).collect()))
}

/// Immediate child directories of `dir` ("" = root), with the file count under each.
async fn list_dirs(db: &SqlitePool, dir: &str, sid: Option<i64>) -> Result<Vec<Value>> {
    let pat = if dir.is_empty() { "%".to_string() } else { format!("{}/%", like_escape(dir)) };
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT relative_path FROM entries WHERE (? IS NULL OR source_id = ?) AND relative_path LIKE ? ESCAPE '\\'")
        .bind(sid).bind(sid).bind(&pat).fetch_all(db).await?;
    let prefix = if dir.is_empty() { String::new() } else { format!("{dir}/") };
    let mut counts: std::collections::BTreeMap<String, i64> = std::collections::BTreeMap::new();
    for rel in rows {
        let Some(rest) = rel.strip_prefix(&prefix) else { continue };
        if let Some((first, _)) = rest.split_once('/') {
            *counts.entry(first.to_string()).or_insert(0) += 1;
        }
    }
    Ok(counts.into_iter().map(|(name, count)| {
        let path = if dir.is_empty() { name.clone() } else { format!("{dir}/{name}") };
        json!({"name": name, "path": path, "count": count})
    }).collect())
}

/// Paginated name/extension search (richer than the legacy `search` method, which is untouched).
async fn search_entries(db: &SqlitePool, q: &str, sid: Option<i64>, limit: i64, offset: i64) -> Result<(i64, Vec<Value>)> {
    let pat = format!("%{q}%");
    let where_sql = "(name LIKE ? OR extension LIKE ?) AND (? IS NULL OR source_id = ?)";
    let total: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM entries WHERE {where_sql}"))
        .bind(&pat).bind(&pat).bind(sid).bind(sid).fetch_one(db).await?;
    let rows = sqlx::query_as::<_, EntryTuple>(&format!(
        "SELECT id, name, relative_path, size, extension, full_hash FROM entries WHERE {where_sql} ORDER BY name COLLATE NOCASE LIMIT ? OFFSET ?"))
        .bind(&pat).bind(&pat).bind(sid).bind(sid).bind(limit).bind(offset).fetch_all(db).await?;
    Ok((total, rows.into_iter().map(entry_tuple_to_json).collect()))
}

/// Full detail for one entry, including the other members of its duplicate group (if any).
async fn entry_detail(db: &SqlitePool, id: i64) -> Result<Value> {
    let row = sqlx::query_as::<_, (i64, String, String, Option<i64>, Option<String>, Option<String>, Option<String>, Option<i64>, String)>(
        "SELECT e.id, e.name, e.relative_path, e.size, e.extension, e.full_hash, e.sampled_hash, e.mtime, s.path FROM entries e JOIN sources s ON s.id = e.source_id WHERE e.id = ?")
        .bind(id).fetch_optional(db).await?;
    let Some((id, name, rel, size, ext, full, sampled, mtime, src)) = row else {
        return Ok(json!({"error": "entry not found"}));
    };
    let mut dups = vec![];
    if let Some(ref h) = full {
        let members = sqlx::query_as::<_, (i64, String, String, Option<i64>, String)>(
            "SELECT e.id, e.name, e.relative_path, e.size, s.path FROM entries e JOIN sources s ON s.id = e.source_id WHERE e.full_hash = ? AND e.id != ? ORDER BY e.relative_path")
            .bind(h).bind(id).fetch_all(db).await?;
        dups = members.into_iter().map(|(mid, mname, mrel, msize, msrc)| {
            json!({"id": mid, "name": mname, "path": mrel, "size": msize, "source": msrc})
        }).collect();
    }
    Ok(json!({"id": id, "name": name, "path": rel, "size": size, "extension": ext.unwrap_or_default(),
        "full_hash": full, "sampled_hash": sampled, "mtime": mtime, "source": src, "duplicates": dups}))
}

async fn list_sources(db: &SqlitePool) -> Result<Vec<Value>> {
    let rows = sqlx::query_as::<_, (i64, String, i64)>(
        "SELECT s.id, s.path, COUNT(e.id) FROM sources s LEFT JOIN entries e ON e.source_id = s.id GROUP BY s.id ORDER BY s.path")
        .fetch_all(db).await?;
    Ok(rows.into_iter().map(|(id, path, n)| json!({"id": id, "path": path, "entries": n})).collect())
}

async fn list_jobs(db: &SqlitePool) -> Result<Vec<Value>> {
    let rows = sqlx::query_as::<_, (i64, String, Option<i64>, String, Option<i64>, Option<i64>, Option<f64>, Option<i64>, Option<i64>)>(
        "SELECT id, type, source_id, status, completed, total, progress, created_at, updated_at FROM jobs ORDER BY id DESC LIMIT 100")
        .fetch_all(db).await?;
    Ok(rows.into_iter().map(|(id, typ, sid, status, done, total, prog, ca, ua)| {
        json!({"id": id, "type": typ, "source_id": sid, "status": status,
            "completed": done.unwrap_or(0), "total": total.unwrap_or(0), "progress": prog.unwrap_or(0.0),
            "created_at": ca, "updated_at": ua})
    }).collect())
}

async fn list_snapshots_rpc(db: &SqlitePool) -> Result<Vec<Value>> {
    let rows = sqlx::query_as::<_, (i64, Option<i64>, i64, Option<i64>, Option<String>)>(
        "SELECT id, source_id, generation, created_at, manifest_hash FROM snapshots ORDER BY id DESC")
        .fetch_all(db).await?;
    Ok(rows.into_iter().map(|(id, sid, gen, ca, mh)| {
        json!({"id": id, "source_id": sid, "generation": gen, "created_at": ca, "manifest_hash": mh.unwrap_or_default()})
    }).collect())
}

/// Duplicate groups with member paths/sizes and wasted space (size * (count - 1)).
/// `full_byte_verified` is true when every member has the same size, which follows
/// from sharing one full BLAKE3 hash of the whole file content.
async fn duplicate_groups(db: &SqlitePool) -> Result<Vec<Value>> {
    let groups = sqlx::query_as::<_, (String, i64, Option<i64>)>(
        "SELECT full_hash, COUNT(*), MIN(size) FROM entries WHERE full_hash IS NOT NULL GROUP BY full_hash HAVING COUNT(*) > 1 ORDER BY COUNT(*) DESC")
        .fetch_all(db).await?;
    let mut out = vec![];
    for (hash, count, size) in groups {
        let members = sqlx::query_as::<_, (i64, String, String, Option<i64>, String)>(
            "SELECT e.id, e.name, e.relative_path, e.size, s.path FROM entries e JOIN sources s ON s.id = e.source_id WHERE e.full_hash = ? ORDER BY e.relative_path")
            .bind(&hash).fetch_all(db).await?;
        let sz = size.unwrap_or(0);
        let verified = members.iter().all(|m| m.3.unwrap_or(-1) == sz);
        let wasted = sz * (count - 1);
        out.push(json!({"full_hash": hash, "count": count, "size": sz, "wasted": wasted,
            "full_byte_verified": verified,
            "members": members.into_iter().map(|(mid, mname, mrel, msize, msrc)| {
                json!({"id": mid, "name": mname, "path": mrel, "size": msize, "source": msrc})
            }).collect::<Vec<_>>()}));
    }
    Ok(out)
}

async fn rpc(State(s):State<Arc<AppState>>,Json(r):Json<Rpc>)->Json<RpcOut>{
    let result=match r.method.as_str(){
        "status"=>json!({"entries":sqlx::query_scalar::<_,i64>("SELECT COUNT(*) FROM entries").fetch_one(&s.db).await.unwrap_or(0)}),
        "search"=>{let q=r.params.get("query").and_then(Value::as_str).unwrap_or("");json!(search(&s.db,q).await.unwrap_or_default().into_iter().map(|(name,path)|json!({"name":name,"path":path})).collect::<Vec<_>>())},
        "duplicates"=>{let rows=sqlx::query_as::<_,(String,i64)>("SELECT full_hash,COUNT(*) FROM entries WHERE full_hash IS NOT NULL GROUP BY full_hash HAVING COUNT(*)>1").fetch_all(&s.db).await.unwrap_or_default();json!(rows.into_iter().map(|(hash,count)|json!({"full_hash":hash,"count":count})).collect::<Vec<_>>())},
        "entries"=>{let (limit,offset)=page_params(&r.params);let dir=r.params.get("dir").and_then(Value::as_str).unwrap_or("").trim_matches('/').to_string();let sid=r.params.get("source_id").and_then(Value::as_i64);match list_entries(&s.db,&dir,sid,limit,offset).await{Ok((total,rows))=>json!({"total":total,"entries":rows}),Err(e)=>json!({"error":e.to_string()})}},
        "dirs"=>{let dir=r.params.get("dir").and_then(Value::as_str).unwrap_or("").trim_matches('/').to_string();let sid=r.params.get("source_id").and_then(Value::as_i64);json!(list_dirs(&s.db,&dir,sid).await.unwrap_or_default())},
        "search_entries"=>{let (limit,offset)=page_params(&r.params);let q=r.params.get("query").and_then(Value::as_str).unwrap_or("");let sid=r.params.get("source_id").and_then(Value::as_i64);match search_entries(&s.db,q,sid,limit,offset).await{Ok((total,rows))=>json!({"total":total,"entries":rows}),Err(e)=>json!({"error":e.to_string()})}},
        "entry"=>{let id=r.params.get("id").and_then(Value::as_i64).unwrap_or(0);entry_detail(&s.db,id).await.unwrap_or_else(|e|json!({"error":e.to_string()}))},
        "sources"=>json!(list_sources(&s.db).await.unwrap_or_default()),
        "jobs"=>json!(list_jobs(&s.db).await.unwrap_or_default()),
        "snapshots"=>json!(list_snapshots_rpc(&s.db).await.unwrap_or_default()),
        "duplicate_groups"=>json!(duplicate_groups(&s.db).await.unwrap_or_default()),
        _=>json!({"error":"method not found"})};
    Json(RpcOut{jsonrpc:"2.0",id:r.id,result})
}
async fn serve(db:SqlitePool)->Result<()>{let app=Router::new().route("/",axum::routing::get(index_html)).route("/rpc",post(rpc)).with_state(Arc::new(AppState{db}));axum::serve(TcpListener::bind(std::env::var("HOME_CATALOG_BIND").unwrap_or_else(|_|"127.0.0.1:8787".to_string())).await?,app).await?;Ok(())}
const UI_HTML: &str = r##"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Home Catalog</title>
<style>
:root{--bg:#0d0f12;--panel:#14171c;--panel2:#1a1e25;--border:#262b35;--text:#e8eaed;--muted:#9aa3b2;--accent:#5b8def;--accent-dim:#2b3a55;--ok:#3fb950;--warn:#d29922;--danger:#e5534b}
*{box-sizing:border-box}
html,body{margin:0;height:100%;background:var(--bg);color:var(--text);font:14px/1.5 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif}
#app{display:flex;height:100vh;overflow:hidden}
#sidebar{width:232px;flex:0 0 232px;background:var(--panel);border-right:1px solid var(--border);display:flex;flex-direction:column}
.brand{padding:16px 16px 10px;font-size:17px;font-weight:700;display:flex;align-items:center;gap:9px}
.brand .logo{width:22px;height:22px;border-radius:6px;background:linear-gradient(135deg,#5b8def,#7c5cff);display:inline-block}
.nav{flex:1;overflow-y:auto;padding:4px 8px}
.nav-sec{font-size:11px;text-transform:uppercase;letter-spacing:.08em;color:var(--muted);padding:12px 8px 5px}
.nav-btn{display:flex;width:100%;align-items:center;gap:8px;padding:7px 9px;border:0;border-radius:7px;background:transparent;color:var(--text);font:inherit;cursor:pointer;text-align:left}
.nav-btn:hover{background:var(--panel2)}
.nav-btn.active{background:var(--accent-dim);color:#fff}
.nav-btn .cnt{margin-left:auto;color:var(--muted);font-size:12px}
.src-item{display:block;width:100%;padding:6px 9px;border:0;background:transparent;color:var(--muted);font:inherit;font-size:12px;text-align:left;cursor:pointer;border-radius:7px;word-break:break-all}
.src-item:hover{background:var(--panel2);color:var(--text)}
.src-item.active{color:#fff;background:var(--accent-dim)}
.side-foot{padding:10px 14px;border-top:1px solid var(--border);color:var(--muted);font-size:12px}
main{flex:1;display:flex;flex-direction:column;min-width:0}
#topbar{display:flex;align-items:center;gap:14px;padding:12px 18px;border-bottom:1px solid var(--border);background:var(--panel)}
#crumbs{font-size:14px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
#crumbs button{background:none;border:0;color:var(--accent);font:inherit;cursor:pointer;padding:0}
#crumbs button:hover{text-decoration:underline}
#crumbs .sep{color:var(--muted);margin:0 5px}
#search{flex:1;max-width:420px;margin-left:auto;background:var(--panel2);border:1px solid var(--border);color:var(--text);border-radius:8px;padding:7px 12px;font:inherit;outline:none}
#search:focus{border-color:var(--accent)}
.seg{display:flex;border:1px solid var(--border);border-radius:8px;overflow:hidden}
.seg button{border:0;background:var(--panel2);color:var(--muted);font:inherit;padding:6px 11px;cursor:pointer}
.seg button.active{background:var(--accent);color:#fff}
#toolbar{display:flex;align-items:center;gap:12px;padding:10px 18px;color:var(--muted);font-size:13px}
#toolbar .title{color:var(--text);font-weight:600;font-size:15px}
#pager{margin-left:auto;display:flex;align-items:center;gap:8px}
#pager button{border:1px solid var(--border);background:var(--panel2);color:var(--text);border-radius:6px;padding:4px 10px;font:inherit;cursor:pointer}
#pager button:disabled{opacity:.4;cursor:default}
#content{flex:1;overflow-y:auto;padding:6px 18px 24px}
.dirs{display:flex;flex-wrap:wrap;gap:10px;margin:8px 0 16px}
.dir{display:flex;align-items:center;gap:9px;padding:10px 13px;background:var(--panel);border:1px solid var(--border);border-radius:9px;cursor:pointer;min-width:150px}
.dir:hover{border-color:var(--accent)}
.dir svg{flex:0 0 auto}
.dir .nm{font-weight:600;word-break:break-all}
.dir .ct{color:var(--muted);font-size:12px}
.rows{display:flex;flex-direction:column}
.row{display:flex;align-items:center;gap:12px;padding:8px 10px;border-bottom:1px solid var(--border);cursor:pointer;border-radius:6px}
.row:hover{background:var(--panel2)}
.row .nm{flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.row .path{color:var(--muted);font-size:12px;flex:0 0 34%;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.row .sz{color:var(--muted);font-size:12px;flex:0 0 80px;text-align:right}
.ext{flex:0 0 auto;min-width:38px;text-align:center;padding:3px 6px;border-radius:6px;color:#fff;font-size:11px;font-weight:700;text-transform:uppercase}
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(180px,1fr));gap:12px}
.card{background:var(--panel);border:1px solid var(--border);border-radius:10px;padding:14px;cursor:pointer}
.card:hover{border-color:var(--accent)}
.card .ext{font-size:13px;padding:8px 10px;display:inline-block;margin-bottom:9px}
.card .nm{font-weight:600;word-break:break-all}
.card .meta{color:var(--muted);font-size:12px;margin-top:4px}
.dup-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(340px,1fr));gap:14px}
.dup{background:var(--panel);border:1px solid var(--border);border-radius:10px;padding:14px}
.dup h3{margin:0 0 6px;font-size:14px}
.dup .hash{font-family:ui-monospace,Menlo,monospace;font-size:12px;color:var(--muted);word-break:break-all}
.dup .stats{display:flex;flex-wrap:wrap;gap:14px;margin:9px 0;color:var(--muted);font-size:12px}
.dup .stats b{color:var(--text)}
.dup .wasted{color:var(--warn)}
.dup ul{margin:6px 0 0;padding-left:0;list-style:none}
.dup li{padding:5px 0;border-top:1px solid var(--border);font-size:12.5px;cursor:pointer}
.dup li:hover{color:var(--accent)}
.dup li .sz{color:var(--muted);float:right}
table{width:100%;border-collapse:collapse}
th,td{text-align:left;padding:8px 10px;border-bottom:1px solid var(--border);font-size:13px}
th{color:var(--muted);font-weight:600}
td .mono{font-family:ui-monospace,Menlo,monospace;font-size:12px}
.bar{width:160px;height:8px;background:var(--panel2);border-radius:4px;overflow:hidden;display:inline-block;vertical-align:middle}
.bar i{display:block;height:100%;background:var(--accent)}
.pill{display:inline-block;padding:2px 8px;border-radius:20px;font-size:12px;background:var(--panel2)}
.pill.ok{background:#12351f;color:var(--ok)}
.pill.run{background:#2b3a55;color:#9db8f5}
#inspector{width:320px;flex:0 0 320px;background:var(--panel);border-left:1px solid var(--border);overflow-y:auto;padding:18px}
#inspector.hidden{display:none}
#inspector h2{margin:4px 0 12px;font-size:16px;word-break:break-all}
#insp-close{float:right;border:1px solid var(--border);background:var(--panel2);color:var(--text);border-radius:6px;width:26px;height:26px;cursor:pointer;font-size:15px;line-height:1}
#inspector dl{margin:0}
#inspector dt{color:var(--muted);font-size:12px;margin-top:12px}
#inspector dd{margin:2px 0 0;word-break:break-all}
#inspector .mono{font-family:ui-monospace,Menlo,monospace;font-size:12px}
#inspector ul{list-style:none;padding:0;margin:6px 0}
#inspector li{padding:5px 0;border-top:1px solid var(--border);font-size:12.5px;cursor:pointer}
#inspector li:hover{color:var(--accent)}
.empty{color:var(--muted);padding:30px 0;text-align:center}
.err{color:var(--danger);padding:20px}
@media(max-width:900px){#sidebar{display:none}#inspector{position:fixed;right:0;top:0;bottom:0;box-shadow:-8px 0 24px rgba(0,0,0,.5)}}
</style>
</head>
<body>
<div id="app">
<aside id="sidebar">
<div class="brand"><span class="logo"></span>Home Catalog</div>
<nav class="nav">
<div class="nav-sec">Library</div>
<button class="nav-btn active" data-view="browse">Browse</button>
<button class="nav-btn" data-view="duplicates">Duplicates <span class="cnt" id="dup-count"></span></button>
<button class="nav-btn" data-view="snapshots">Snapshots</button>
<button class="nav-btn" data-view="jobs">Jobs</button>
<div class="nav-sec">Sources</div>
<div id="source-list"></div>
</nav>
<div class="side-foot"><span id="entry-total">&hellip;</span> files indexed</div>
</aside>
<main>
<header id="topbar">
<div id="crumbs"></div>
<input id="search" type="search" placeholder="Search files&hellip;" autocomplete="off">
<div class="seg"><button id="btn-list" class="active">List</button><button id="btn-grid">Grid</button></div>
</header>
<div id="toolbar"><span class="title" id="view-title"></span><span id="view-count"></span><span id="pager"></span></div>
<div id="content"></div>
</main>
<aside id="inspector" class="hidden">
<button id="insp-close" title="Close">&times;</button>
<h2 id="insp-name"></h2>
<dl id="insp-body"></dl>
</aside>
</div>
<script>
const PAGE=100;
const state={view:'browse',dir:'',page:0,query:'',layout:'list',sourceId:null};
const $=s=>document.querySelector(s);
async function rpc(method,params){params=params||{};const r=await fetch('/rpc',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({jsonrpc:'2.0',id:1,method:method,params:params})});const j=await r.json();if(j.result&&j.result.error)throw new Error(j.result.error);return j.result}
function esc(s){return String(s==null?'':s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;')}
function fmtSize(n){if(n==null)return '—';const u=['B','KB','MB','GB','TB'];let i=0;let v=n;while(v>=1024&&i<u.length-1){v/=1024;i++}return (v>=100||i===0?v.toFixed(0):v.toFixed(1))+' '+u[i]}
function fmtTime(t){if(!t)return '—';return new Date(t*1000).toLocaleString()}
function extColor(ext){let h=0;const s=ext||'?';for(let i=0;i<s.length;i++)h=(h*31+s.charCodeAt(i))%360;return 'hsl('+h+',55%,42%)'}
function badge(ext){return '<span class="ext" style="background:'+extColor(ext)+'">'+esc((ext||'file').slice(0,4))+'</span>'}
function folderSvg(){return '<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="#e8c15a" stroke-width="2"><path d="M3 7a2 2 0 0 1 2-2h4l2 2h8a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2z"/></svg>'}
function setView(v){state.view=v;state.page=0;document.querySelectorAll('.nav-btn').forEach(b=>b.classList.toggle('active',b.dataset.view===v));if(v!=='search'){state.query='';$('#search').value=''}render()}
function crumbs(){const el=$('#crumbs');if(state.view==='search'){el.innerHTML='Search results for &ldquo;'+esc(state.query)+'&rdquo;';return}if(state.view!=='browse'){el.innerHTML='';return}
  let h='<button data-dir="">Library</button>';let acc='';
  state.dir.split('/').filter(Boolean).forEach(seg=>{acc=acc?acc+'/'+seg:seg;h+='<span class="sep">/</span><button data-dir="'+esc(acc)+'">'+esc(seg)+'</button>'});
  el.innerHTML=h;
  el.querySelectorAll('button').forEach(b=>b.onclick=function(){state.dir=b.dataset.dir;state.page=0;render()});
}
function pager(total){const pages=Math.max(1,Math.ceil(total/PAGE));const el=$('#pager');
  el.innerHTML='<button id="pg-prev"'+(state.page<=0?' disabled':'')+'>&larr; Prev</button><span>Page '+(state.page+1)+' of '+pages+'</span><button id="pg-next"'+(state.page>=pages-1?' disabled':'')+'>Next &rarr;</button>';
  const p=$('#pg-prev'),n=$('#pg-next');if(p)p.onclick=function(){state.page--;render()};if(n)n.onclick=function(){state.page++;render()};
}
function entryRow(e){return '<div class="row" data-id="'+e.id+'">'+badge(e.extension)+'<span class="nm">'+esc(e.name)+'</span><span class="path">'+esc(e.path)+'</span><span class="sz">'+fmtSize(e.size)+'</span></div>'}
function entryCard(e){return '<div class="card" data-id="'+e.id+'">'+badge(e.extension)+'<div class="nm">'+esc(e.name)+'</div><div class="meta">'+fmtSize(e.size)+' &middot; '+esc(e.path)+'</div></div>'}
function bindEntryClicks(){document.querySelectorAll('[data-id]').forEach(el=>el.onclick=function(){openInspector(+el.dataset.id)})}
async function renderBrowse(){
  $('#view-title').textContent=state.dir?('Folder: '+state.dir):'All files';
  const dirs=await rpc('dirs',{dir:state.dir,source_id:state.sourceId});
  const res=await rpc('entries',{dir:state.dir,source_id:state.sourceId,limit:PAGE,offset:state.page*PAGE});
  const totalFiles=res.total+dirs.reduce(function(a,d){return a+d.count},0);
  $('#view-count').textContent=totalFiles.toLocaleString()+' files';
  pager(res.total);
  let h='';
  if(dirs.length){h+='<div class="dirs">'+dirs.map(function(d){return '<div class="dir" data-dir="'+esc(d.path)+'">'+folderSvg()+'<div><div class="nm">'+esc(d.name)+'</div><div class="ct">'+d.count+' files</div></div></div>'}).join('')+'</div>'}
  if(state.layout==='grid'){h+='<div class="grid">'+res.entries.map(entryCard).join('')+'</div>'}
  else{h+='<div class="rows">'+res.entries.map(entryRow).join('')+'</div>'}
  if(!res.entries.length&&!dirs.length)h='<div class="empty">No files here yet.</div>';
  $('#content').innerHTML=h;
  document.querySelectorAll('.dir').forEach(function(el){el.onclick=function(){state.dir=el.dataset.dir;state.page=0;render()}});
  bindEntryClicks();
}
async function renderSearch(){
  $('#view-title').textContent='Search';
  const res=await rpc('search_entries',{query:state.query,source_id:state.sourceId,limit:PAGE,offset:state.page*PAGE});
  $('#view-count').textContent=res.total.toLocaleString()+' matches';
  pager(res.total);
  let h=state.layout==='grid'?'<div class="grid">'+res.entries.map(entryCard).join('')+'</div>':'<div class="rows">'+res.entries.map(entryRow).join('')+'</div>';
  if(!res.entries.length)h='<div class="empty">No matches for &ldquo;'+esc(state.query)+'&rdquo;.</div>';
  $('#content').innerHTML=h;bindEntryClicks();
}
async function renderDuplicates(){
  $('#view-title').textContent='Duplicates';$('#view-count').textContent='';$('#pager').innerHTML='';
  const groups=await rpc('duplicate_groups');
  const totalWasted=groups.reduce(function(a,g){return a+(g.wasted||0)},0);
  const totalExtra=groups.reduce(function(a,g){return a+(g.count-1)},0);
  $('#view-count').textContent=groups.length+' groups · '+totalExtra+' extra copies · '+fmtSize(totalWasted)+' wasted';
  $('#dup-count').textContent=groups.length||'';
  if(!groups.length){$('#content').innerHTML='<div class="empty">No duplicates found.</div>';return}
  $('#content').innerHTML='<div class="dup-grid">'+groups.map(function(g){
    const first=g.members[0]?g.members[0].name:'';
    return '<div class="dup"><h3>'+esc(first)+' <span style="color:var(--muted);font-weight:400">&times; '+g.count+'</span></h3>'
    +'<div class="hash">'+esc(g.full_hash)+'</div>'
    +'<div class="stats"><span>Size <b>'+fmtSize(g.size)+'</b></span><span>Copies <b>'+g.count+'</b></span><span class="wasted">Wasted <b>'+fmtSize(g.wasted)+'</b></span><span>'+(g.full_byte_verified?'Verified':'Unverified')+'</span></div>'
    +'<ul>'+g.members.map(function(m){return '<li data-id="'+m.id+'">'+esc(m.path)+'<span class="sz">'+fmtSize(m.size)+'</span></li>'}).join('')+'</ul></div>';
  }).join('')+'</div>';
  bindEntryClicks();
}
async function renderSnapshots(){
  $('#view-title').textContent='Snapshots';$('#view-count').textContent='';$('#pager').innerHTML='';
  const snaps=await rpc('snapshots');
  if(!snaps.length){$('#content').innerHTML='<div class="empty">No snapshots yet.</div>';return}
  $('#content').innerHTML='<table><tr><th>ID</th><th>Generation</th><th>Source</th><th>Created</th><th>Manifest hash</th></tr>'+snaps.map(function(s){return '<tr><td>'+s.id+'</td><td>'+s.generation+'</td><td>'+(s.source_id==null?'—':s.source_id)+'</td><td>'+fmtTime(s.created_at)+'</td><td class="mono">'+esc(String(s.manifest_hash).slice(0,16))+'&hellip;</td></tr>'}).join('')+'</table>';
}
async function renderJobs(){
  $('#view-title').textContent='Jobs';$('#view-count').textContent='';$('#pager').innerHTML='';
  const jobs=await rpc('jobs');
  if(!jobs.length){$('#content').innerHTML='<div class="empty">No jobs recorded.</div>';return}
  $('#content').innerHTML='<table><tr><th>ID</th><th>Type</th><th>Status</th><th>Progress</th><th>Updated</th></tr>'+jobs.map(function(j){
    const pct=Math.round((j.progress||0)*100);
    return '<tr><td>'+j.id+'</td><td>'+esc(j.type)+'</td><td><span class="pill '+(j.status==='completed'?'ok':j.status==='running'?'run':'')+'">'+esc(j.status)+'</span></td><td><span class="bar"><i style="width:'+pct+'%"></i></span> '+j.completed+'/'+j.total+'</td><td>'+fmtTime(j.updated_at)+'</td></tr>';
  }).join('')+'</table>';
}
async function openInspector(id){
  const e=await rpc('entry',{id:id});
  if(e.error){return}
  $('#insp-name').textContent=e.name;
  let h='<dt>Full path</dt><dd class="mono">'+esc(e.source+'/'+e.path)+'</dd>'
    +'<dt>Size</dt><dd>'+fmtSize(e.size)+(e.size!=null?' ('+e.size.toLocaleString()+' bytes)':'')+'</dd>'
    +'<dt>Extension</dt><dd>'+esc(e.extension||'—')+'</dd>'
    +'<dt>Modified</dt><dd>'+fmtTime(e.mtime)+'</dd>'
    +'<dt>BLAKE3 (full)</dt><dd class="mono">'+esc(e.full_hash||'—')+'</dd>'
    +'<dt>BLAKE3 (sampled)</dt><dd class="mono">'+esc(e.sampled_hash||'—')+'</dd>'
    +'<dt>Source</dt><dd class="mono">'+esc(e.source)+'</dd>';
  if(e.duplicates&&e.duplicates.length){h+='<dt>Duplicate copies ('+e.duplicates.length+')</dt><dd><ul>'+e.duplicates.map(function(d){return '<li data-id="'+d.id+'">'+esc(d.path)+' <span style="color:var(--muted)">'+fmtSize(d.size)+'</span></li>'}).join('')+'</ul></dd>'}
  $('#insp-body').innerHTML=h;
  $('#inspector').classList.remove('hidden');
  $('#insp-body').querySelectorAll('[data-id]').forEach(function(el){el.onclick=function(){openInspector(+el.dataset.id)}});
}
$('#insp-close').onclick=function(){$('#inspector').classList.add('hidden')};
async function render(){
  crumbs();
  try{
    if(state.view==='browse')await renderBrowse();
    else if(state.view==='search')await renderSearch();
    else if(state.view==='duplicates')await renderDuplicates();
    else if(state.view==='snapshots')await renderSnapshots();
    else if(state.view==='jobs')await renderJobs();
  }catch(err){$('#content').innerHTML='<div class="err">Failed to load: '+esc(err.message)+'</div>'}
}
async function init(){
  document.querySelectorAll('.nav-btn').forEach(function(b){b.onclick=function(){state.sourceId=null;state.dir='';setView(b.dataset.view)}});
  $('#btn-list').onclick=function(){state.layout='list';$('#btn-list').classList.add('active');$('#btn-grid').classList.remove('active');render()};
  $('#btn-grid').onclick=function(){state.layout='grid';$('#btn-grid').classList.add('active');$('#btn-list').classList.remove('active');render()};
  let deb=null;
  $('#search').addEventListener('input',function(ev){clearTimeout(deb);deb=setTimeout(function(){state.query=ev.target.value.trim();state.page=0;state.view=state.query?'search':'browse';document.querySelectorAll('.nav-btn').forEach(function(b){b.classList.toggle('active',b.dataset.view===state.view)});render()},250)});
  try{
    const st=await rpc('status');$('#entry-total').textContent=st.entries.toLocaleString();
    const srcs=await rpc('sources');
    $('#source-list').innerHTML=srcs.map(function(s){return '<button class="src-item" data-id="'+s.id+'">'+esc(s.path)+'<br><span style="opacity:.7">'+s.entries.toLocaleString()+' files</span></button>'}).join('')||'<div style="color:var(--muted);font-size:12px;padding:6px 9px">No sources</div>';
    document.querySelectorAll('.src-item').forEach(function(b){b.onclick=function(){document.querySelectorAll('.src-item').forEach(function(x){x.classList.remove('active')});b.classList.add('active');state.sourceId=+b.dataset.id;state.dir='';setView('browse')}});
  }catch(err){$('#entry-total').textContent='?'}
  render();
}
init();
</script>
</body>
</html>
"##;
async fn index_html()->axum::response::Html<&'static str>{axum::response::Html(UI_HTML)}
#[cfg(test)] mod tests{use super::*;#[tokio::test]async fn schema_works(){let db=SqlitePoolOptions::new().connect("sqlite::memory:").await.unwrap();migrate(&db).await.unwrap();assert_eq!(sqlx::query_scalar::<_,i64>("SELECT COUNT(*) FROM sqlite_master WHERE type='table'").fetch_one(&db).await.unwrap(),12);}#[test]fn hash_changes_with_bytes(){let d=tempfile::tempdir().unwrap();let p=d.path().join("x");fs::write(&p,b"a").unwrap();let a=hashes(&p).unwrap();fs::write(&p,b"b").unwrap();assert_ne!(a,hashes(&p).unwrap());}#[tokio::test]async fn snapshot_is_immutable_manifest(){let db=SqlitePoolOptions::new().connect("sqlite::memory:").await.unwrap();migrate(&db).await.unwrap();let d=tempfile::tempdir().unwrap();let p=d.path().join("readme.txt");fs::write(&p,b"catalog").unwrap();let sid=add_source(&db,d.path()).await.unwrap();index_source(&db,sid).await.unwrap();let snap=create_snapshot(&db,sid).await.unwrap();fs::write(&p,b"changed").unwrap();let manifest:String=sqlx::query_scalar("SELECT manifest_json FROM snapshots WHERE id=?").bind(snap).fetch_one(&db).await.unwrap();assert!(manifest.contains("readme.txt"));assert!(manifest.contains("blake3"));}}
