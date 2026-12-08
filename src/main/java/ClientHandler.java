import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

// used Runner here to handle user properly if one user is disconnected it won't affect other user.
public class ClientHandler implements Runnable {
    private final Socket clientSocket;
    private static final Object listLock = new Object();
    private static ConcurrentHashMap<String, String> map = new ConcurrentHashMap<>();
    private static ConcurrentHashMap<String, Long> secondsMap = new ConcurrentHashMap<>();
    private static ConcurrentHashMap<String, Long> miliSecondMap = new ConcurrentHashMap<>();
    private static ConcurrentHashMap<String, ArrayList<String>> listMap = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, Deque<BlockedWaiter>> waitersMap = new ConcurrentHashMap<>();
    private boolean setMulti = false;
    Queue<String> transctionQueue = new ArrayDeque<>();

    // different socketClient for every different user.
    public ClientHandler(Socket socket) {
        this.clientSocket = socket;
    }

    private static class BlockedWaiter {
        String poppedKey;
        String poppedValue;
        boolean fulfilled = false;
    }

    // this run function is used to send response to the user.
    @Override
    public void run() {
        try {
            // inputStream is used to read multiple requests from the user.
            InputStream inputStream = clientSocket.getInputStream();
            byte[] buffer = new byte[1024];
            int bytesRead;
            while ((bytesRead = inputStream.read(buffer)) != -1 || (!setMulti && !transctionQueue.isEmpty())) {
                String rawRequest = new String(buffer, 0, bytesRead, StandardCharsets.UTF_8);
                String[] parts = rawRequest.split("\r\n");
                if (parts.length < 3) continue;

                String command = parts[2];
                if(command.equalsIgnoreCase("MULTI")){
                    setMulti = true;
                    clientSocket.getOutputStream().write("+OK\r\n".getBytes());
                }
                else if (command.equalsIgnoreCase("EXEC")) {
                    if(setMulti == false){
                        clientSocket.getOutputStream().write("-ERR EXEC without MULTI\r\n".getBytes());
                    }
                    else if(transctionQueue.isEmpty()){
                        setMulti = false;
                        clientSocket.getOutputStream().write("*0\r\n".getBytes());
                    }
                    else {
                        setMulti = false;
                    }
                }
                // if setMulti is true, to include all the next function inside the queue until "EXEC" is called
                else if(setMulti){
                    transctionQueue.add(rawRequest);
                    clientSocket.getOutputStream().write("+QUEUED\r\n".getBytes());
                }

                // To execute all the commands
                if (!setMulti) {
                    if(!transctionQueue.isEmpty()){
                        String input = transctionQueue.poll();
                        parts = input.split("\r\n");
                        command = parts[2];
                    }
                    if (command.equalsIgnoreCase("PING")) {
                        clientSocket.getOutputStream().write("+PONG\r\n".getBytes());
                    } else if (command.equalsIgnoreCase("ECHO")) {
                        String arg = parts[4];
                        byte[] argBytes = arg.getBytes(StandardCharsets.UTF_8);
                        String response = "$" + argBytes.length + "\r\n" + arg + "\r\n";
                        clientSocket.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));
                    } else if (command.equalsIgnoreCase("SET")) {
                        map.put(parts[4], parts[6]);
                        secondsMap.remove(parts[4]);
                        miliSecondMap.remove(parts[4]);
                        if (parts.length > 8) {
                            if (parts[8].equalsIgnoreCase("EX")) {
                                secondsMap.put(parts[4], System.currentTimeMillis() + Long.parseLong(parts[10]) * 1000L);
                            } else if (parts[8].equalsIgnoreCase("PX")) {
                                miliSecondMap.put(parts[4], System.currentTimeMillis() + Long.parseLong(parts[10]));
                            }
                        }
                        clientSocket.getOutputStream().write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
                    } else if (command.equalsIgnoreCase("GET")) {
                        String arg = parts[4];
                        String value = map.get(arg);
                        if (value == null) {
                            clientSocket.getOutputStream().write("$-1\r\n".getBytes());
                        } else if (secondsMap.get(arg) != null && secondsMap.get(arg) <= System.currentTimeMillis()) {
                            map.remove(arg);
                            secondsMap.remove(arg);
                            clientSocket.getOutputStream().write("$-1\r\n".getBytes());
                        } else if (miliSecondMap.get(arg) != null && miliSecondMap.get(arg) <= System.currentTimeMillis()) {
                            map.remove(arg);
                            miliSecondMap.remove(arg);
                            clientSocket.getOutputStream().write("$-1\r\n".getBytes());
                        } else {
                            byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
                            String response = "$" + valueBytes.length + "\r\n" + value + "\r\n";
                            clientSocket.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));
                        }
                    } else if (command.equalsIgnoreCase("RPUSH")) {
                        synchronized (listLock) {
                            String arg = parts[4];
                            ArrayList<String> list = listMap.get(arg);
                            if (list == null) {
                                listMap.put(parts[4], new ArrayList<>());
                            }
                            int i = 6;
                            while (i < parts.length) {
                                list = listMap.get(arg);
                                list.add(parts[i]);
                                i += 2;
                            }
                            String response = ":" + list.size() + "\r\n";
                            clientSocket.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));
                            notifyWaiters(parts[4], list);
                        }
                    } else if (command.equalsIgnoreCase("LRANGE")) {
                        synchronized (listLock) {
                            if (!listMap.containsKey(parts[4])) {
                                clientSocket.getOutputStream().write("*0\r\n".getBytes());
                            } else {
                                ArrayList<String> list = listMap.get(parts[4]);
                                int start_index = Integer.parseInt(parts[6]);
                                int end_index = Integer.parseInt(parts[8]);
                                if (start_index < 0) {
                                    start_index = Math.max(0, list.size() + start_index);
                                }
                                if (end_index < 0) {
                                    end_index = list.size() + end_index;
                                }
                                if (start_index > end_index || list.size() <= start_index || end_index < 0) {
                                    clientSocket.getOutputStream().write("*0\r\n".getBytes());
                                } else {
                                    if (end_index >= list.size()) {
                                        end_index = list.size() - 1;
                                    }
                                    String response = "*" + (end_index - start_index + 1) + "\r\n";
                                    while (start_index <= end_index && start_index < list.size()) {
                                        String item = list.get(start_index);
                                        byte[] itemBytes = item.getBytes(StandardCharsets.UTF_8);
                                        response += "$" + itemBytes.length + "\r\n" + item + "\r\n";
                                        start_index++;
                                    }
                                    clientSocket.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));

                                }
                            }
                        }
                    } else if (command.equalsIgnoreCase("LPUSH")) {
                        synchronized (listLock) {
                            String arg = parts[4];
                            ArrayList<String> list = listMap.get(arg);
                            if (list == null) {
                                listMap.put(parts[4], new ArrayList<>());
                            }
                            int i = 6;
                            while (i < parts.length) {
                                list = listMap.get(arg);
                                list.addFirst(parts[i]);
                                i += 2;
                            }
                            String response = ":" + list.size() + "\r\n";
                            clientSocket.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));
                            notifyWaiters(arg, list);
                        }
                    } else if (command.equalsIgnoreCase("LLEN")) {
                        String key = parts[4];
                        List<String> list = listMap.get(key);
                        int size = (list == null) ? 0 : list.size();
                        String response = ":" + size + "\r\n";
                        clientSocket.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));
                    } else if (command.equalsIgnoreCase("LPOP")) {
                        String key = parts[4];
                        List<String> list = listMap.get(key);

                        if (parts.length > 6) {
                            int count = Integer.parseInt(parts[6]);
                            if (list == null || count <= 0) {
                                clientSocket.getOutputStream().write("*0\r\n".getBytes(StandardCharsets.UTF_8));
                            } else {
                                synchronized (list) {
                                    if (list.isEmpty()) {
                                        clientSocket.getOutputStream().write("*0\r\n".getBytes(StandardCharsets.UTF_8));
                                    } else {
                                        int popCount = Math.min(count, list.size());
                                        StringBuilder sb = new StringBuilder();
                                        sb.append("*").append(popCount).append("\r\n");

                                        for (int i = 0; i < popCount; i++) {
                                            String removed = list.removeFirst();
                                            byte[] itemBytes = removed.getBytes(StandardCharsets.UTF_8);
                                            sb.append("$").append(itemBytes.length).append("\r\n")
                                                    .append(removed).append("\r\n");
                                        }
                                        if (list.isEmpty()) {
                                            listMap.remove(key);
                                        }
                                        clientSocket.getOutputStream().write(sb.toString().getBytes(StandardCharsets.UTF_8));
                                    }
                                }
                            }
                        } else {
                            if (list == null) {
                                clientSocket.getOutputStream().write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
                            } else {
                                synchronized (list) {
                                    if (list.isEmpty()) {
                                        clientSocket.getOutputStream().write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
                                    } else {
                                        String removedItem = list.removeFirst();
                                        if (list.isEmpty()) {
                                            listMap.remove(key);
                                        }
                                        byte[] itemBytes = removedItem.getBytes(StandardCharsets.UTF_8);
                                        String response = "$" + itemBytes.length + "\r\n" + removedItem + "\r\n";
                                        clientSocket.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));
                                    }
                                }
                            }
                        }
                    } else if (command.equalsIgnoreCase("BLPOP")) {
                        double timeoutSeconds = Double.parseDouble(parts[parts.length - 1]);
                        long timeoutMillis = (long) (timeoutSeconds * 1000L);
                        ArrayList<String> keys = new ArrayList<>();
                        for (int i = 4; i < parts.length - 2; i += 2) {
                            keys.add(parts[i]);
                        }

                        String poppedKey = null;
                        String poppedValue = null;

                        synchronized (listLock) {
                            // 1. Check if any key already has an item
                            for (String key : keys) {
                                ArrayList<String> list = listMap.get(key);
                                if (list != null && !list.isEmpty()) {
                                    poppedKey = key;
                                    poppedValue = list.removeFirst();
                                    if (list.isEmpty()) listMap.remove(key);
                                    break;
                                }
                            }

                            // 2. Only block if ALL lists were empty
                            if (poppedValue == null) {
                                BlockedWaiter waiter = new BlockedWaiter();
                                for (String key : keys) {
                                    waitersMap.computeIfAbsent(key, k -> new ArrayDeque<>()).addLast(waiter);
                                }

                                long deadline = (timeoutMillis > 0) ? System.currentTimeMillis() + timeoutMillis : 0L;
                                while (!waiter.fulfilled) {
                                    try {
                                        if (timeoutSeconds == 0) {
                                            listLock.wait();
                                        } else {
                                            long remaining = deadline - System.currentTimeMillis();
                                            if (remaining <= 0) break;
                                            listLock.wait(remaining);
                                        }
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                        break;
                                    }
                                }

                                // 3. Clean up waiter safely
                                for (String key : keys) {
                                    Deque<BlockedWaiter> waiterQue = waitersMap.get(key);
                                    if (waiterQue != null) {
                                        waiterQue.remove(waiter);
                                        if (waiterQue.isEmpty()) waitersMap.remove(key);
                                    }
                                }

                                if (waiter.fulfilled) {
                                    poppedKey = waiter.poppedKey;
                                    poppedValue = waiter.poppedValue;
                                }
                            }
                        }

                        // 4. Write RESP response (*2 array if popped, *-1 if timed out)
                        if (poppedValue == null) {
                            clientSocket.getOutputStream().write("*-1\r\n".getBytes(StandardCharsets.UTF_8));
                        } else {
                            byte[] keyBytes = poppedKey.getBytes(StandardCharsets.UTF_8);
                            byte[] valBytes = poppedValue.getBytes(StandardCharsets.UTF_8);
                            String response = "*2\r\n"
                                    + "$" + keyBytes.length + "\r\n" + poppedKey + "\r\n"
                                    + "$" + valBytes.length + "\r\n" + poppedValue + "\r\n";
                            clientSocket.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));
                        }
                    } else if (command.equalsIgnoreCase("INCR")) {
                        String key = parts[4];
                        if (!map.containsKey(key)) {
                            map.put(key, "1");
                            clientSocket.getOutputStream().write((":" + "1" + "\r\n").getBytes());
                        } else {
                            try {
                                Long value = Long.parseLong(map.get(key)) + 1;
                                map.put(key, String.valueOf(value));
                                clientSocket.getOutputStream().write((":" + map.get(key) + "\r\n").getBytes());
                            } catch (NumberFormatException e) {
                                clientSocket.getOutputStream().write("-ERR value is not an integer or out of range\r\n".getBytes());
                            }
                        }

                    }
                    clientSocket.getOutputStream().flush();
                }

            }
        } catch (IOException e) {
            System.err.println("Client connection error: " + e.getMessage());
        } finally {
            try {
                clientSocket.close();
            } catch (IOException e) {
                e.printStackTrace();
            }
        }
    }

    // notify waiter if any element is added for BLPOP function
    private static void notifyWaiters(String key, ArrayList<String> list) {
        Deque<BlockedWaiter> queue = waitersMap.get(key);
        if (queue == null || queue.isEmpty()) return;

        boolean wokeAny = false;
        while (!queue.isEmpty() && !list.isEmpty()) {
            BlockedWaiter waiter = queue.pollFirst();
            if (waiter != null && !waiter.fulfilled) {
                waiter.poppedKey = key;
                waiter.poppedValue = list.removeFirst();
                waiter.fulfilled = true;
                wokeAny = true;
            }
        }

        if (list.isEmpty()) listMap.remove(key);
        if (queue.isEmpty()) waitersMap.remove(key);
        if (wokeAny) listLock.notifyAll();
    }
}
