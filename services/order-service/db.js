import Database from 'better-sqlite3';
import { dirname, join } from 'path';
import { fileURLToPath } from 'url';

const __dirname = dirname(fileURLToPath(import.meta.url));
const db = new Database(join(__dirname, 'order.db'));

db.exec(`
  CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY,
    userId TEXT NOT NULL,
    productId TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    totalPrice REAL NOT NULL,
    status TEXT NOT NULL,          -- PENDING, COMPLETED, FAILED
    paymentStatus TEXT NOT NULL,   -- PENDING, COMPLETED, FAILED
    inventoryStatus TEXT NOT NULL  -- PENDING, COMPLETED, FAILED
  )
`);

export default db;
