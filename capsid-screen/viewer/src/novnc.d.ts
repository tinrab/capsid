// What the page uses of noVNC, which has no types of its own.
declare module '@novnc/novnc' {
  type Socket = object;

  interface Events {
    connect: CustomEvent;
    clipboard: CustomEvent<{ text: string }>;
    credentialsrequired: CustomEvent;
  }

  export default class RFB {
    static messages: {
      fbUpdateRequest(
        socket: Socket,
        incremental: boolean,
        x: number,
        y: number,
        width: number,
        height: number,
      ): void;
    };

    scaleViewport: boolean;
    viewOnly: boolean;

    // Not in its documentation, so an upgrade has to check them.
    protected _sock: Socket;
    protected _fbWidth: number;
    protected _fbHeight: number;

    constructor(target: HTMLElement, channel: WebSocket, options: { shared: boolean });

    addEventListener<K extends keyof Events>(name: K, listener: (event: Events[K]) => void): void;
    clipboardPasteFrom(text: string): void;
    focus(): void;
  }
}
