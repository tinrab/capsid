// What a fake daemon or a fake guest API needs to answer this SDK, for
// `@capsidjs/testing`.

export { decodeFrames, encodeFrame, encodeFrames, readFrames } from './frame.ts';
export * from './generated/constants.ts';
export { type Reply, type Request, Transport } from './transport.ts';
