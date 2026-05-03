const { Kafka, logLevel } = require('kafkajs')

const groupId = process.argv[2] || 'chat-server'
const consumerLabel = process.argv[3] || 'A'

const kafka = new Kafka({
  clientId: `chat-consumer-${consumerLabel}`,
  brokers: ['localhost:9092'],
  logLevel: logLevel.WARN,
})

const consumer = kafka.consumer({ groupId })

async function main() {
  await consumer.connect()
  await consumer.subscribe({ topic: 'chat-messages', fromBeginning: true })

  console.log(`[server-${consumerLabel} | group=${groupId}] listening...`)

  await consumer.run({
    eachMessage: async ({ partition, message }) => {
      const raw = message.value.toString()
      let chat
      try {
        chat = JSON.parse(raw)
      } catch {
        // Skip malformed messages so one bad payload doesn't halt the consumer.
        console.warn(`[server-${consumerLabel}] [p${partition}@${message.offset}] skipping non-JSON: ${raw}`)
        return
      }
      const time = new Date(chat.sentAt).toLocaleTimeString()
      console.log(
        `[server-${consumerLabel}] [p${partition}@${message.offset}] ` +
        `#${chat.roomId} ${time} <${chat.user}> ${chat.text}`
      )
    },
  })
}

const shutdown = async () => {
  console.log(`\n[server-${consumerLabel}] shutting down...`)
  await consumer.disconnect()
  process.exit(0)
}
process.on('SIGINT', shutdown)
process.on('SIGTERM', shutdown)

main().catch((err) => {
  console.error(err)
  process.exit(1)
})
