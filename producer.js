// Silence KafkaJS's "default partitioner changed" warning before requiring it.
process.env.KAFKAJS_NO_PARTITIONER_WARNING = '1'

const { Kafka, logLevel } = require('kafkajs')

const [user, roomId, ...textParts] = process.argv.slice(2)
const text = textParts.join(' ')

if (!user || !roomId || !text) {
  console.error('Usage: node producer.js <user> <roomId> <message>')
  process.exit(1)
}

const kafka = new Kafka({
  clientId: 'chat-producer',
  brokers: ['localhost:9092'],
  // Quiet KafkaJS's own logger; real errors still surface via thrown exceptions.
  logLevel: logLevel.NOTHING,
})

const producer = kafka.producer({
  // Dedupe retries on the broker side — no duplicates from network glitches.
  // KafkaJS will automatically force acks=-1 when this is true.
  idempotent: true,
  // Idempotence requires this to be <= 5.
  maxInFlightRequests: 5,
})

async function main() {
  await producer.connect()

  const chatMessage = {
    user,
    roomId,
    text,
    sentAt: new Date().toISOString(),
  }

  const result = await producer.send({
    topic: 'chat-messages',
    // Wait for ALL in-sync replicas to ack. (-1 and 'all' are equivalent.)
    // Required for the durability guarantee the idempotent producer provides.
    acks: -1,
    messages: [
      { key: roomId, value: JSON.stringify(chatMessage) },
    ],
  })

  console.log(`sent → partition=${result[0].partition} offset=${result[0].baseOffset} payload=${JSON.stringify(chatMessage)}`)
  await producer.disconnect()
}

main().catch((err) => {
  console.error(err)
  process.exit(1)
})
