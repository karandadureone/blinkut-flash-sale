// Smaller, fast rerun of the flash-sale spike (for the deployed URL and quick local reruns).
// Usage: k6 run -e BASE_URL=https://... -e USERS=60 -e STOCK=10 loadtest/k6/smoke.js
import * as flashSale from './flash-sale.js';

export const options = flashSale.options;
export const setup = flashSale.setup;
export const teardown = flashSale.teardown;
export const handleSummary = flashSale.handleSummary;
export default flashSale.default;
