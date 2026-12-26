// The picture: one topic with six partitions, seen through a window of 26 places.
// SHORT: how many places a partition's newest record lies behind the edge. COUNT: how many records it shows.
export const P = 6, SLOTS = 26, SHORT = [0, 2, 1, 4, 0, 3], COUNT = [25, 23, 22, 21, 24, 20]
// Kafka's `range` assignor for one topic: neighbours stay together, and the first members take what does not divide.
export const range = m => { const each = Math.floor(P / m), over = P % m, own = []; for (let i = 0; i < m; i++) for (let j = 0; j < each + (i < over ? 1 : 0); j++) own.push(i); return own }
