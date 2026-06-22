import grpc from '@grpc/grpc-js';
import protoLoader from '@grpc/proto-loader';
import { join, dirname } from 'path';
import { fileURLToPath } from 'url';
import { v4 as uuidv4 } from 'uuid';
import db from './db.js';
import { getConsumer, producer, connectProducer, runWithRetry } from '../../shared/kafka.js';

const __dirname = dirname(fileURLToPath(import.meta.url));
const PROTO_PATH = join(__dirname, '../../shared/proto/user.proto');

const packageDefinition = protoLoader.loadSync(PROTO_PATH, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});

const userProto = grpc.loadPackageDefinition(packageDefinition).user;

function getUser(call, callback) {
  try {
    const user = db.prepare('SELECT * FROM users WHERE id = ?').get(call.request.id);
    if (user) {
      callback(null, user);
    } else {
      callback({
        code: grpc.status.NOT_FOUND,
        details: 'User not found',
      });
    }
  } catch (err) {
    callback({
      code: grpc.status.INTERNAL,
      details: err.message,
    });
  }
}

function createUser(call, callback) {
  try {
    const { name, email, balance } = call.request;
    const id = uuidv4();
    db.prepare('INSERT INTO users (id, name, email, balance) VALUES (?, ?, ?, ?)')
      .run(id, name, email, balance);
    const user = db.prepare('SELECT * FROM users WHERE id = ?').get(id);
    callback(null, user);
  } catch (err) {
    callback({
      code: grpc.status.INTERNAL,
      details: err.message,
    });
  }
}

function listUsers(call, callback) {
  try {
    const users = db.prepare('SELECT * FROM users').all();
    callback(null, { users });
  } catch (err) {
    callback({
      code: grpc.status.INTERNAL,
      details: err.message,
    });
  }
}

function startGrpcServer() {
  const server = new grpc.Server();
  server.addService(userProto.UserService.service, {
    GetUser: getUser,
    CreateUser: createUser,
    ListUsers: listUsers,
  });
  
  server.bindAsync('0.0.0.0:50051', grpc.ServerCredentials.createInsecure(), (err, port) => {
    if (err) {
      console.error('Failed to bind User gRPC server:', err);
      return;
    }
    console.log(`User gRPC Service running at http://0.0.0.0:${port}`);
  });
}

async function startKafkaConsumer() {
  const consumer = getConsumer('user-service-group');
  await consumer.connect();
  await consumer.subscribe({ topics: ['order.created', 'compensation.refund'], fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const valueStr = message.value.toString();
      console.log(`[User Service] Received event on topic ${topic}:`, valueStr);
      try {
        const data = JSON.parse(valueStr);

        if (topic === 'order.created') {
          const { orderId, userId, totalPrice } = data;
          const user = db.prepare('SELECT * FROM users WHERE id = ?').get(userId);

          if (!user) {
            console.error(`[User Service] User ${userId} not found for order ${orderId}`);
            await producer.send({
              topic: 'payment.failed',
              messages: [{ value: JSON.stringify({ orderId, userId, reason: 'user_not_found' }) }]
            });
            return;
          }

          if (user.balance >= totalPrice) {
            db.prepare('UPDATE users SET balance = balance - ? WHERE id = ?').run(totalPrice, userId);
            console.log(`[User Service] Deducted $${totalPrice} from user ${userId}. New balance: $${user.balance - totalPrice}`);
            
            await producer.send({
              topic: 'payment.completed',
              messages: [{ value: JSON.stringify({ orderId, userId, amount: totalPrice }) }]
            });
          } else {
            console.log(`[User Service] Insufficient funds for user ${userId}. Balance: $${user.balance}, Order Total: $${totalPrice}`);
            await producer.send({
              topic: 'payment.failed',
              messages: [{ value: JSON.stringify({ orderId, userId, reason: 'insufficient_funds' }) }]
            });
          }
        } else if (topic === 'compensation.refund') {
          const { orderId, userId, amount } = data;
          db.prepare('UPDATE users SET balance = balance + ? WHERE id = ?').run(amount, userId);
          const user = db.prepare('SELECT * FROM users WHERE id = ?').get(userId);
          console.log(`[User Service] Refunded $${amount} to user ${userId} for order ${orderId}. New balance: $${user ? user.balance : 'N/A'}`);
        }
      } catch (err) {
        console.error('[User Service] Error processing message:', err);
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
