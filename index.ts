import { sendOrderToQueue, type Order } from "./sendtosqs";
import { checkingForOrderInQueue } from "./worker";
import { receiveSQSQueue } from "./consumer";

async function runFullFlow() {
  const order: Order = {
    orderId: "111111",
    userId: "abc",
    quantity: 10,
    type: "buy",
  };

  console.log("Sending order to queue...");
  await sendOrderToQueue(order);

  console.log("Running worker...");
  await checkingForOrderInQueue(true); // Single iteration for testing

  console.log("Running consumer...");
  await receiveSQSQueue(true); // Single iteration for testing
}

runFullFlow().catch(console.error);