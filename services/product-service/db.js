import Database from 'better-sqlite3';
import { dirname, join } from 'path';
import { fileURLToPath } from 'url';
import { v4 as uuidv4 } from 'uuid';

const __dirname = dirname(fileURLToPath(import.meta.url));
const db = new Database(join(__dirname, 'product.db'));

db.exec(`
  CREATE TABLE IF NOT EXISTS products (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    price REAL NOT NULL,
    stock INTEGER NOT NULL
  )
`);

// Seed initial data if empty
const countStmt = db.prepare('SELECT COUNT(*) as count FROM products');
const { count } = countStmt.get();

if (count === 0) {
  const insert = db.prepare('INSERT INTO products (id, name, price, stock) VALUES (?, ?, ?, ?)');
  insert.run('product-laptop-id-1111', 'Laptop', 999.99, 10);
  insert.run('product-phone-id-2222', 'Smartphone', 499.99, 20);
  insert.run('product-headphones-id-3333', 'Headphones', 99.99, 100);
  console.log('Seeded Product database with Laptop, Smartphone, and Headphones');
}

export default db;
