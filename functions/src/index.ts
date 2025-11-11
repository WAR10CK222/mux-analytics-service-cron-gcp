import dotenv from "dotenv";
dotenv.config();

import { onRequest } from "firebase-functions/v2/https";
// import { onSchedule } from "firebase-functions/v2/scheduler";

import admin from "firebase-admin";
import { getFunctions } from "firebase-admin/functions"
admin.initializeApp();
const database = admin.database();

import Mux from "@mux/mux-node";
import { onTaskDispatched } from "firebase-functions/tasks";
import { logger } from "firebase-functions";

import "./pubsub";

const muxClient = new Mux();

const fetchVideoViewsWithinTimeframe = async (start: string, end: string, page: number = 1, order: "asc" | "desc" = "asc", limit: number = 10000) => {
    const videoViews = await muxClient.data.videoViews.list({
        timeframe: [start, end],
        order_direction: order,
        page: page,
    });
    return videoViews;
};

const fetchTimeframefromDB = async (): Promise<string[]> => {
    const cronStateRef = database.ref("cronState");
    const lastCronState = await cronStateRef.get();
    const startTimestamp: string = lastCronState.exists() ? lastCronState.val()['lastTimestamp'] : (Date.now() / 1000 - 43200).toFixed(0);
    const endTimestamp: string = (Date.now() / 1000).toFixed(0);
    await cronStateRef.child("lastTimestamp").set(endTimestamp);
    return [startTimestamp, endTimestamp];
}

exports.helloWorld = onRequest({ timeoutSeconds: 3600, invoker: "private", labels: { "name": "Mux Data Cron", "description": "Fetches views for last 12 hours timestamp and pushes to enrich all the views" } }, async (request, response) => {
    const [startTimestamp, endTimestamp] = await fetchTimeframefromDB();
    const videoViews = await fetchVideoViewsWithinTimeframe(startTimestamp, endTimestamp);
    const queue = getFunctions().taskQueue("enrichView");
    for (let view of videoViews.data) {
        queue.enqueue(view);
    }
    response.status(200).json({ views: videoViews.data.length, data: videoViews.data });
});

const enrichMuxView = async (viewId: string) => {
    const view = await muxClient.data.videoViews.retrieve(viewId);
    return view.data;
}

exports.enrichView = onTaskDispatched({
    labels: {
        "name": "Enrich View",
        "description": "Enriches the view data and pushes to realtime database"
    },
    rateLimits: {
        'maxConcurrentDispatches': 5,
        'maxDispatchesPerSecond': 5,
    },
    retryConfig: {
        maxAttempts: 3,
        minBackoffSeconds: 1,
        maxBackoffSeconds: 60
    }
}, async (task) => {
    const view = task.data;
    const enrichedView = await enrichMuxView(view.id);
    // Push to realtime database
    const nodeRef = database.ref("views").child(view.id);
    await nodeRef.set(enrichedView);
    logger.debug("Done.", enrichedView);
})