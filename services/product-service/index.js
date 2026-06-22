import grpc from '@grpc/grpc-js';
import protoLoader from '@grpc/proto-loader';
import { join, dirname } from 'path';
import { fileURLToPath } from 'url';
import { v4 as uuidv4 } from 'uuid';
import db from './db.js';
import { getConsumer, producer, connectProducer, runWithRetry } from '../../shared/kafka.js';

const __dirname = dirname(fileURLToPath(import.meta.url));
const PROTO_PATH = join(__dirname, '../../shared/proto/product.proto');

const packageDefinition = protoLoader.loadSync(PROTO_PATH, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});

const productProto = grpc.loadPackageDefinition(packageDefinition).product;

function getProduct(call, callback) {
  try {
    const product = db.prepare('SELECT * FROM products WHERE id = ?').get(call.request.id);
    if (product) {
      callback(null, product);
    } else {
      callback({
        code: grpc.status.NOT_FOUND,
        details: 'Product not found',
      });
    }
  } catch (err) {
    callback({
      code: grpc.status.INTERNAL,
      details: err.message,
    });
  }
}

function createProduct(call, callback) {
  try {
    const { name, price, stock } = call.request;
    const id = uuidv4();
    db.prepare('INSERT INTO products (id, name, price, stock) VALUES (?, ?, ?, ?)')
      .run(id, name, price, stock);
    const product = db.prepare('SELECT * FROM products WHERE id = ?').get(id);
    callback(null, product);
  } catch (err) {
    callback({
      code: grpc.status.INTERNAL,
      details: err.message,
    });
  }
}

function listProducts(call, callback) {
  try {
    const products = db.prepare('SELECT * FROM products').all();
    callback(null, { products });
  } catch (err) {
    callback({
      code: grpc.status.INTERNAL,
      details: err.message,
    });
  }
}

function startGrpcServer() {
  const server = new grpc.Server();
  server.addService(productProto.ProductService.service, {
    GetProduct: getProduct,
    CreateProduct: createProduct,
    ListProducts: listProducts,
  });
  
  server.bindAsync('0.0.0.0:50052', grpc.ServerCredentials.createInsecure(), (err, port) => {
    if (err) {
      console.error('Failed to bind Product gRPC server:', err);
      return;
    }
    console.log(`Product gRPC Service running at http://0.0.0.0:${port}`);
  });
}

async function startKafkaConsumer() {
  const consumer = getConsumer('product-service-group');
  await consumer.connect();
  await consumer.subscribe({ topics: ['order.created', 'compensation.restock'], fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const valueStr = message.value.toString();
      console.log(`[Product Service] Received event on topic ${topic}:`, valueStr);
      try {
        const data = JSON.parse(valueStr);

        if (topic === 'order.created') {
          const { orderId, productId, quantity } = data;
          const product = db.prepare('SELECT * FROM products WHERE id = ?').get(productId);

          if (!product) {
            console.error(`[Product Service] Product ${productId} not found for order ${orderId}`);
            await producer.send({
              topic: 'inventory.failed',
              messages: [{ value: JSON.stringify({ orderId, productId, reason: 'product_not_found' }) }]
            });
            return;
          }

          if (product.stock >= quantity) {
            db.prepare('UPDATE products SET stock = stock - ? WHERE id = ?').run(quantity, productId);
            console.log(`[Product Service] Reserved stock for product ${productId}. Qty: ${quantity}. New stock: ${product.stock - quantity}`);

            await producer.send({
              topic: 'inventory.reserved',
              messages: [{ value: JSON.stringify({ orderId, productId, quantity }) }]
            });
          } else {
            console.log(`[Product Service] Insufficient stock for product ${productId}. Stock: ${product.stock}, Requested: ${quantity}`);
            await producer.send({
              topic: 'inventory.failed',
              messages: [{ value: JSON.stringify({ orderId, productId, reason: 'insufficient_stock' }) }]
            });
          }
        } else if (topic === 'compensation.restock') {
          const { orderId, productId, quantity } = data;
          db.prepare('UPDATE products SET stock = stock + ? WHERE id = ?').run(quantity, productId);
          const product = db.prepare('SELECT * FROM products WHERE id = ?').get(productId);
          console.log(`[Product Service] Restocked product ${productId} by qty ${quantity} for order ${orderId}. New stock: ${product ? product.stock : 'N/A'}`);
        }
      } catch (err) {
        console.error('[Product Service] Error processing message:', err);
      }
    }
  });
}

async function main() {
  await runWithRetry(async () => {
    await connectProducer();
    await startKafkaConsumer();
  });
  startGrpcServer();
}

main().catch(console.error);
