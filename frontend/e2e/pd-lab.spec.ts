import { test, expect } from '@playwright/test';

test.describe('llm-d P/D Disaggregation Lab E2E Suite', () => {
  test('1-9: Topology, Node Separation, Node & NIXL Inspectors, Live Streaming Request, and Timeline Provenance', async ({
    page,
  }) => {
    const errors: string[] = [];
    page.on('pageerror', (err) => errors.push(err.message));

    await page.goto('/');

    // 1 & 2. Execution mode banner is visible
    await expect(page.getByTestId('execution-mode-banner')).toBeVisible();
    await expect(page.getByTestId('execution-mode-badge')).toContainText(
      /MODE/i
    );

    // 3. Topology renders prefill and decode on separate nodes
    await expect(page.getByTestId('node-separation-banner')).toBeVisible();
    await expect(page.getByTestId('prefill-node-name')).not.toHaveText('n/a', {
      timeout: 15_000,
    });
    await expect(page.getByTestId('decode-node-name')).not.toHaveText('n/a', {
      timeout: 15_000,
    });
    const prefillNode = await page
      .getByTestId('prefill-node-name')
      .textContent();
    const decodeNode = await page.getByTestId('decode-node-name').textContent();
    expect(prefillNode).toBeTruthy();
    expect(decodeNode).toBeTruthy();
    expect(prefillNode).not.toEqual(decodeNode);

    // 4. Open Node Inspector for Prefill and Decode workers
    await page.getByTestId('inspect-prefill-btn').click();
    await expect(page.getByTestId('node-inspector-panel')).toBeVisible();
    await expect(page.getByTestId('inspector-node-title')).toContainText(
      'Prefill Worker'
    );

    await page.getByTestId('inspect-decode-btn').click();
    await expect(page.getByTestId('inspector-node-title')).toContainText(
      'Decode Worker'
    );

    // 5 & 9. Open NIXL Transfer Connection Inspector and check provenance badges
    await page.getByTestId('inspect-nixl-btn').click();
    await expect(page.getByTestId('nixl-inspector-panel')).toBeVisible();
    await expect(page.getByTestId('metric-nixl-xfer-count')).toBeVisible();

    // 6. Send a streaming disaggregated request and observe output
    await page.getByTestId('send-request-btn').click();
    await expect(page.getByTestId('latest-ttft-ms')).toBeVisible({
      timeout: 30_000,
    });
    const streamOut = await page
      .getByTestId('streaming-text-output')
      .textContent();
    expect(streamOut?.length).toBeGreaterThan(10);

    // 7 & 8. Navigate to Request Timeline and inspect 11-stage overview, NIXL stage provenance, Decode execution card, waterfall, and trace spans
    await page.getByTestId('tab-timeline').click();
    await expect(page.getByTestId('screen-timeline')).toBeVisible();
    await expect(page.getByTestId('lifecycle-stage-overview')).toBeVisible();
    await expect(
      page.getByTestId('lifecycle-stage-prefill_execution')
    ).toBeVisible();
    await expect(
      page.getByTestId('lifecycle-stage-kv_cache_transfer')
    ).toBeVisible();
    await expect(
      page.getByTestId('lifecycle-stage-token_streaming')
    ).toBeVisible();

    // Select a stage and verify interactive stage inspector
    await page.getByTestId('lifecycle-stage-prefill_execution').click();
    await expect(page.getByTestId('selected-stage-inspector')).toBeVisible();
    await expect(page.getByTestId('selected-stage-inspector')).toContainText(
      'Prefill Execution & KV-Cache Production'
    );

    // Verify NIXL KV-cache transfer card and per-request span unavailable accuracy rule
    await expect(page.getByTestId('timeline-nixl-stage-card')).toBeVisible();
    await expect(
      page.getByTestId('nixl-per-request-span-status')
    ).toContainText(/unavailable/i);

    // Verify Decode Execution & Token Streaming card + collapsible token stream
    await expect(
      page.getByTestId('timeline-decode-execution-card')
    ).toBeVisible();
    await expect(page.getByTestId('collapsible-token-stream')).toBeVisible();
    await page
      .getByTestId('collapsible-token-stream')
      .locator('summary')
      .click();

    // Verify milestone waterfall and hierarchical OTel trace spans
    await expect(page.getByTestId('request-lifecycle-waterfall')).toBeVisible();
    await expect(
      page.getByTestId('lifecycle-stage-kv_cache_transfer')
    ).toContainText(/Inferred \(Post-Prefill\)/i);
    await expect(
      page.getByTestId('lifecycle-stage-request_completion')
    ).toContainText(/Milestone/i);
    await expect(
      page.getByTestId('lifecycle-event-kv_transfer_observed')
    ).toContainText(/Inferred Position \(Post-Prefill\)/i);
    await expect(
      page.getByTestId('lifecycle-event-response_headers_received')
    ).toBeVisible();
    await expect(
      page.getByTestId('lifecycle-event-request_completed')
    ).toContainText(/Milestone · E2E Summary:/i);
    await expect(page.getByTestId('trace-spans-table')).toBeVisible();

    if (process.env.E2E_SCREENSHOT_DIR) {
      await page.screenshot({
        path: `${process.env.E2E_SCREENSHOT_DIR}/timeline-overview-live.png`,
        fullPage: true,
      });
    }

    expect(errors).toEqual([]);
  });

  test('10-12: Controlled Benchmark Experiment, Learning Lab Navigation, and Responsive Viewports', async ({
    page,
  }) => {
    // Desktop viewport
    await page.setViewportSize({ width: 1440, height: 900 });
    await page.goto('/');

    // 10. Navigate to Experiments and run a short benchmark suite
    await page.getByTestId('tab-experiments').click();
    await expect(page.getByTestId('screen-experiments')).toBeVisible();
    await page.getByTestId('exp-repetitions').fill('2');
    await page.getByTestId('run-benchmark-btn').click();
    await expect(page.getByTestId('benchmark-summary-panel')).toBeVisible({
      timeout: 45_000,
    });
    await expect(page.getByTestId('bench-ttft-summary')).toBeVisible();
    await expect(page.getByTestId('benchmark-samples-table')).toBeVisible();

    // 11. Navigate to Learning Lab and switch topics
    await page.getByTestId('tab-learning').click();
    await expect(page.getByTestId('screen-learning-lab')).toBeVisible();
    await page.getByTestId('learning-topic-lws-vs-disaggregatedset').click();
    await expect(page.getByTestId('learning-active-title')).toContainText(
      'LeaderWorkerSet (LWS) vs. DisaggregatedSet'
    );

    // 12. Mobile viewport responsiveness check
    await page.setViewportSize({ width: 390, height: 844 });
    await page.getByTestId('tab-topology').click();
    await expect(page.getByTestId('node-separation-banner')).toBeVisible();
    await expect(page.getByTestId('request-playground')).toBeVisible();
  });
});
