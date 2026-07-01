import { useSocketContext } from '../context/SocketContext.js';

export function useSocket() {
  return useSocketContext();
}
