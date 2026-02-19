require('dotenv').config();
const fastify = require('fastify')({ logger: true });
const { Pool } = require('pg');

const pool = new Pool({
  connectionString: process.env.DATABASE_URL || 'postgres://admin:password@localhost:5432/onboard_db'
});

// Helper to simulate event publishing (since we deferred AWS)
async function simulateEventBridgePublish(event) {
    fastify.log.info(`[MOCK AWS] Published event to EventBridge: ${JSON.stringify(event)}`);
}

fastify.post('/clients', async (request, reply) => {
  const client = await pool.connect();
  
  try {
    const { name, email } = request.body;

    // Start Transaction
    await client.query('BEGIN');

    // 1. Insert User
    const userRes = await client.query(
      'INSERT INTO onboard.users (name, email, status) VALUES ($1, $2, $3) RETURNING id',
      [name, email, 'PENDING']
    );
    const userId = userRes.rows[0].id;

    // 2. Insert into Outbox (Transactional consistency)
    const eventPayload = { userId, name, email };
    const outboxRes = await client.query(
      'INSERT INTO onboard.outbox (event_type, payload) VALUES ($1, $2) RETURNING *',
      ['CustomerOnboardRequested', JSON.stringify(eventPayload)]
    );

    // Commit Transaction
    await client.query('COMMIT');

    // Trigger background process or log (Simulating the poller picking slightly later)
    setTimeout(() => {
        simulateEventBridgePublish(outboxRes.rows[0]);
    }, 100);

    return reply.status(201).send({ 
        message: 'Client created and event queued', 
        userId, 
        eventId: outboxRes.rows[0].id 
    });

  } catch (err) {
    await client.query('ROLLBACK');
    fastify.log.error(err);
    return reply.status(500).send({ error: 'Database transaction failed' });
  } finally {
    client.release();
  }
});

const start = async () => {
  try {
    await fastify.listen({ port: 3000 });
  } catch (err) {
    fastify.log.error(err);
    process.exit(1);
  }
};

start();
