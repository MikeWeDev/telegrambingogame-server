import { io } from "socket.io-client";
const FRONTEND_URL = process.env.FRONTEND_URL;

const socket = io(FRONTEND_URL, {
  autoConnect: false, // we'll connect manually
});

 export default socket;
