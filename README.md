# mimic

# Order Processing System with AWS SQS and SNS

This project implements an order processing system using AWS SQS and SNS. It sends orders to an SQS queue, processes them with a worker, and publishes results to an SNS topic, notifying subscribed users via email. Built with TypeScript and Bun.

## Features
- Send orders to an SQS queue (`sendtosqs.ts`).
- Worker polls SQS queue, simulates order execution, and sends results to a response queue (`worker.ts`).
- Consumer polls response queue and publishes results to SNS for email notifications (`consumer.ts`).
- Subscribe users to SNS topic via email (`add.ts`).
- Orchestrated flow: prompt for email, subscribe to SNS, wait for confirmation, then run order processing (`run-flow.ts`).


# Run
```
bun index.ts
```

# Test
```
bun test test/integration.test.ts 
```

# ENV

```
AWS_ACCESS_KEY_ID=
AWS_SECRET_ACCESS_KEY=
SQS_QUEUE_URL=
SQS_QUEUE_URL_RESPONSE=
 SNS_TOPIC_ARN=

```
