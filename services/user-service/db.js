import Database from 'better-sqlite3';
import { dirname, join } from 'path';
import { fileURLToPath } from 'url';
import { v4 as uuidv4 } from 'uuid';

const __dirname = dirname(fileURLToPath(import.meta.url));
const db = new Database(join(__dirname, 'user.db'));

db.exec(`
  CREATE TABLE IF NOT EXISTS users (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    email TEXT UNIQUE NOT NULL,
    balance REAL NOT NULL
  )
`);

// Seed initial data if empty
const countStmt = db.prepare('SELECT COUNT(*) as count FROM users');
const { count } = countStmt.get();

if (count === 0) {
  const insert = db.prepare('INSERT INTO users (id, name, email, balance) VALUES (?, ?, ?, ?)');
  insert.run('user-alice-id-1111', 'Alice', 'alice@example.com', 100.00);
  insert.run('user-bob-id-2222', 'Bob', 'bob@example.com', 20.00);
  insert.run('user-charlie-id-3333', 'Charlie', 'charlie@example.com', 500.00);
  console.log('Seeded User database with Alice, Bob, and Charlie');
}

export default db;
