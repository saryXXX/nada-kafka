import grpc from '@grpc/grpc-js';
import protoLoader from '@grpc/proto-loader';
import { join, dirname } from 'path';
import { fileURLToPath } from 'url';
import { v4 as uuidv4 } from 'uuid';
import db from './db.js';
import { getConsumer, producer, connectProducer, createTopics, runWithRetry } from '../../shared/kafka.js';

const __dirname = dirname(fileURLToPath(import.meta.url));

// Load order.proto
const ORDER_PROTO_PATH = join(__dirname, '../../shared/proto/order.proto');
const orderPackageDefinition = protoLoader.loadSync(ORDER_PROTO_PATH, {
  keepCase: true, longs: String, enums: String, defaults: true, oneofs: true,
});
const orderProto = grpc.loadPackageDefinition(orderPackageDefinition).order;

// Load product.proto (to call ProductService)
const PRODUCT_PROTO_PATH = join(__dirname, '../../shared/proto/product.proto');
const productPackageDefinition = protoLoader.loadSync(PRODUCT_PROTO_PATH, {
  keepCase: true, longs: String, enums: String, defaults: true, oneofs: true,
});
const productProto = grpc.loadPackageDefinition(productPackageDefinition).product;

const productClient = new productProto.ProductService('localhost:50052', grpc.credentials.createInsecure());

function getProductPrice(productId) {
  return new Promise((resolve, reject) => {
    productClient.GetProduct({ id: productId }, (err, response) => {
      if (err) {
        reject(err);
      } else {
        resolve(response.price);
      }
    });
  });
}

function getOrder(call, callback) {
  try {
    const order = db.prepare('SELECT * FROM orders WHERE id = ?').get(call.request.id);
    if (order) {
      callback(null, order);
    } else {
      callback({ code: grpc.status.NOT_FOUND, details: 'Order not found' });
    }
  } catch (err) {
    callback({ code: grpc.status.INTERNAL, details: err.message });
  }
}

async function createOrder(call, callback) {
  try {
    const { userId, productId, quantity } = call.request;
    const price = await getProductPrice(productId);
    const totalPrice = price * quantity;
    const orderId = uuidv4();

    db.prepare(`
      INSERT INTO orders (id, userId, productId, quantity, totalPrice, status, paymentStatus, inventoryStatus)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    `).run(orderId, userId, productId, quantity, totalPrice, 'PENDING', 'PENDING', 'PENDING');

    console.log(`[Order Service] Created PENDING order ${orderId} for user ${userId}. Total: $${totalPrice}`);

    await producer.send({
      topic: 'order.created',
      messages: [{
        value: JSON.stringify({ orderId, userId, productId, quantity, totalPrice }),
      }],
    });

    const order = db.prepare('SELECT * FROM orders WHERE id = ?').get(orderId);
    callback(null, order);
  } catch (err) {
    console.error('[Order Service] Failed to create order:', err);
    callback({ code: grpc.status.INTERNAL, details: err.message });
  }
}

function listOrders(call, callback) {
  try {
    const orders = db.prepare('SELECT * FROM orders').all();
    callback(null, { orders });
  } catch (err) {
    callback({ code: grpc.status.INTERNAL, details: err.message });
  }
}

function startGrpcServer() {
  const server = new grpc.Server();
  server.addService(orderProto.OrderService.service, {
    GetOrder: getOrder,
    CreateOrder: createOrder,
    ListOrders: listOrders,
  });
  
  server.bindAsync('0.0.0.0:50053', grpc.ServerCredentials.createInsecure(), (err, port) => {
    if (err) {
      console.error('Failed to bind Order gRPC server:', err);
      return;
    }
    console.log(`Order gRPC Service running at http://0.0.0.0:${port}`);
  });
}

async function startKafkaConsumer() {
  const consumer = getConsumer('order-service-group');
  await consumer.connect();
  await consumer.subscribe({
    topics: ['payment.completed', 'payment.failed', 'inventory.reserved', 'inventory.failed'],
    fromBeginning: false
  });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const valueStr = message.value.toString();
      console.log(`[Order Service] Received event on topic ${topic}:`, valueStr);
      try {
        const data = JSON.parse(valueStr);
        const { orderId } = data;

        const order = db.prepare('SELECT * FROM orders WHERE id = ?').get(orderId);
        if (!order) {
          console.error(`[Order Service] Order ${orderId} not found`);
          return;
        }

        if (order.status !== 'PENDING') {
          console.log(`[Order Service] Order ${orderId} is already finalized (status: ${order.status})`);
          return;
        }

        let newPaymentStatus = order.paymentStatus;
        let newInventoryStatus = order.inventoryStatus;

        if (topic === 'payment.completed') {
          newPaymentStatus = 'COMPLETED';
        } else if (topic === 'payment.failed') {
          newPaymentStatus = 'FAILED';
        } else if (topic === 'inventory.reserved') {
          newInventoryStatus = 'COMPLETED';
        } else if (topic === 'inventory.failed') {
          newInventoryStatus = 'FAILED';
        }

        // Update database with latest step status
        db.prepare(`
          UPDATE orders 
          SET paymentStatus = ?, inventoryStatus = ? 
          WHERE id = ?
        `).run(newPaymentStatus, newInventoryStatus, orderId);

        console.log(`[Order Service] Updated order ${orderId} step statuses - Payment: ${newPaymentStatus}, Inventory: ${newInventoryStatus}`);

        // If both steps are resolved (no longer PENDING)
        if (newPaymentStatus !== 'PENDING' && newInventoryStatus !== 'PENDING') {
          let finalStatus = 'PENDING';
          if (newPaymentStatus === 'COMPLETED' && newInventoryStatus === 'COMPLETED') {
            finalStatus = 'COMPLETED';
            console.log(`[Order Service] Order ${orderId} completed successfully!`);
          } else {
            finalStatus = 'FAILED';
            console.log(`[Order Service] Order ${orderId} failed.`);
            
            // Compounding compensations
            if (newPaymentStatus === 'FAILED' && newInventoryStatus === 'COMPLETED') {
              console.log(`[Order Service] Triggering COMPENSATION: restock product ${order.productId} for order ${orderId}`);
              await producer.send({
                topic: 'compensation.restock',
                messages: [{ value: JSON.stringify({ orderId, productId: order.productId, quantity: order.quantity }) }]
              });
            }
            if (newInventoryStatus === 'FAILED' && newPaymentStatus === 'COMPLETED') {
              console.log(`[Order Service] Triggering COMPENSATION: refund user ${order.userId} amount $${order.totalPrice} for order ${orderId}`);
              await producer.send({
                topic: 'compensation.refund',
                messages: [{ value: JSON.stringify({ orderId, userId: order.userId, amount: order.totalPrice }) }]
              });
            }
          }
          
          db.prepare("UPDATE orders SET status = ? WHERE id = ?").run(finalStatus, orderId);
        }
      } catch (err) {
        console.error('[Order Service] Error processing message:', err);
      }
    }
  });
}

async function main() {
  await runWithRetry(async () => {
    await createTopics([
      'order.created',
      'payment.completed',
      'payment.failed',
      'inventory.reserved',
      'inventory.failed',
      'compensation.refund',
      'compensation.restock'
    ]);
    await connectProducer();
    await startKafkaConsumer();
  });
  startGrpcServer();
}

main().catch(console.error);
