const {Kafka} = require('kafkajs')
const fs = require('fs')
const csv = require('csv-parser')

const bootstrapServers = ['localhost:19092']
const topic = 'trade-data'

const csvPath = "C:\\Users\\Gigleaz\\Downloads\\trades_data.csv"

const createProducer = async () => {
    const kafka = new Kafka ({
        clientId: 'trade-publisher',
        brokers: bootstrapServers
    })

    const producer = kafka.producer()
    await producer.connect()
    return producer
}

const publishFromCsv = async (csvPath) => {
    const producer = await createProducer()
    console.log(producer)

    return new Promise((resolve, reject) => {
        const stream = fs.createReadStream(csvPath)
            .pipe(csv())
            .on('data', async(row) => {
                const messageValue = {
                    block_time: row.block_time,
                    transaction_signature: row.transaction_signature,
                    block_num: row.block_num,
                    program_id: row.program_id,
                    trade_type: row.trade_type,
                    wallet_address: row.wallet_address,
                    token_address: row.token_address,
                    is_buy: row.is_buy,
                    amount_in_sol: row.amount_in_sol,
                    amount_in_token: row.amount_in_token,
                    change_in_sol: row.change_in_sol,
                    change_in_tokens: row.change_in_tokens,
                    price_in_sol: row.price_in_sol,
                    virtual_sol_reserves: row.virtual_sol_reserves,
                    virtual_token_reserves: row.virtual_token_reserves,
                    real_sol_reserves: row.real_sol_reserves,
                    real_token_reserves: row.real_token_reserves,
                    fee_recipient: row.fee_recipient,
                    fee_basis_points: row.fee_basis_points,
                    fee_amount: row.fee_amount,
                    creator_address: row.creator_address,
                    creator_fee_basis_points: row.creator_fee_basis_points,
                    creator_fee_amount: row.creator_fee_amount,
                    ingested_at: row.ingested_at
                }

                try {
                    await producer.send({
                        topic,
                        messages: [
                            {
                                value: JSON.stringify(messageValue)
                            }
                        ]
                    })
                } catch (err) {
                    console.error('Failed to send message', err)
                }
            })
            .on("end", async () => {
                await producer.disconnect();
                console.log("CSV file fully processed and published.");
                resolve();
            })
            .on("error", (err) => {
                console.error("Error in CSV read:", err);
                reject(err);
            })
    })
}

publishFromCsv(csvPath)
  .then(() => console.log("Done"))
  .catch(err => console.error("Error:", err))