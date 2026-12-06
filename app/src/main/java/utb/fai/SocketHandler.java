package utb.fai;

import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;

public class SocketHandler {
	Socket mySocket;
	String clientID;
	ActiveHandlers activeHandlers;

	/** Jméno uživatele (null, dokud si ho nenastaví) */
	volatile String userName = null;

	/** Seznam diskuzních místností, ve kterých se klient nachází */
	final Set<String> groups = Collections.synchronizedSet(new LinkedHashSet<>());

	ArrayBlockingQueue<String> messages = new ArrayBlockingQueue<String>(20);
	CountDownLatch startSignal = new CountDownLatch(2);

	OutputHandler outputHandler = new OutputHandler();
	InputHandler inputHandler = new InputHandler();
	volatile boolean inputFinished = false;

	public SocketHandler(Socket mySocket, ActiveHandlers activeHandlers) {
		this.mySocket = mySocket;
		clientID = mySocket.getInetAddress().toString() + ":" + mySocket.getPort();
		this.activeHandlers = activeHandlers;
		// Každý nový klient je automaticky v místnosti "public"
		this.groups.add("public");
	}

	/**
	 * Zjistí, zda tento klient sdílí s jiným klientem alespoň jednu místnost.
	 */
	boolean sharesRoomWith(SocketHandler other) {
		synchronized (this.groups) {
			for (String room : this.groups) {
				if (other.groups.contains(room)) {
					return true;
				}
			}
		}
		return false;
	}

	class OutputHandler implements Runnable {
		public void run() {
			OutputStreamWriter writer;
			try {
				System.err.println("DBG>Output handler starting for " + clientID);
				startSignal.countDown();
				startSignal.await();
				System.err.println("DBG>Output handler running for " + clientID);
				writer = new OutputStreamWriter(mySocket.getOutputStream(), "UTF-8");
				writer.write("You are connected from " + clientID + "\r\n");
				writer.write("Please enter your name:\r\n");
				writer.flush();
				while (!inputFinished) {
					String m = messages.take();
					if (inputFinished) {
						break;
					}
					writer.write(m + "\r\n");
					writer.flush();
					System.err.println("DBG>Message sent to " + clientID + ":" + m + "\n");
				}
			} catch (IOException e) {
				e.printStackTrace();
			} catch (InterruptedException e) {
				e.printStackTrace();
			}
			System.err.println("DBG>Output handler for " + clientID + " has finished.");
		}
	}

	class InputHandler implements Runnable {
		public void run() {
			try {
				System.err.println("DBG>Input handler starting for " + clientID);
				startSignal.countDown();
				startSignal.await();
				System.err.println("DBG>Input handler running for " + clientID);

				activeHandlers.add(SocketHandler.this);
				BufferedReader reader = new BufferedReader(new InputStreamReader(mySocket.getInputStream(), "UTF-8"));
				String request;

				while ((request = reader.readLine()) != null) {
					if (request.isEmpty()) {
						continue;
					}

					// 1. Dokud uživatel nemá jméno, první platný vstup ho nastaví
					if (userName == null) {
						String candidate = request;
						if (candidate.startsWith("#setMyName ")) {
							candidate = candidate.substring("#setMyName ".length());
						}
						if (!activeHandlers.setUserName(SocketHandler.this, candidate)) {
							messages.offer("Invalid or already taken name. Please enter a name without spaces:");
						}
						continue;
					}

					// 2. Zpracování příkazů
					if (request.startsWith("#setMyName ")) {
						String newName = request.substring("#setMyName ".length());
						if (!activeHandlers.setUserName(SocketHandler.this, newName)) {
							messages.offer("Invalid or already taken name. Name must not contain spaces.");
						}
					} else if (request.startsWith("#sendPrivate ")) {
						String[] parts = request.split(" ", 3);
						if (parts.length == 3) {
							String targetName = parts[1];
							String privateMsg = parts[2];
							String formatted = "[" + userName + "] >> " + privateMsg;
							if (!activeHandlers.sendPrivateMessage(SocketHandler.this, targetName, formatted)) {
								messages.offer("User " + targetName + " not found.");
							}
						}
					} else if (request.startsWith("#join ")) {
						String roomName = request.substring("#join ".length()).trim();
						if (!roomName.isEmpty() && !roomName.matches(".*\\s.*")) {
							groups.add(roomName);
						}
					} else if (request.startsWith("#leave ")) {
						String roomName = request.substring("#leave ".length()).trim();
						groups.remove(roomName);
					} else if (request.equals("#groups")) {
						String roomList;
						synchronized (groups) {
							roomList = String.join(",", groups);
						}
						messages.offer(roomList);
					} else {
						// 3. Běžná zpráva do všech místností, ve kterých uživatel je
						String formatted = "[" + userName + "] >> " + request;
						System.out.println(formatted);
						activeHandlers.sendMessageToRooms(SocketHandler.this, formatted);
					}
				}

				inputFinished = true;
				messages.offer("OutputHandler, wakeup and die!");
			} catch (UnknownHostException e) {
				e.printStackTrace();
			} catch (IOException e) {
				e.printStackTrace();
			} catch (InterruptedException e) {
				e.printStackTrace();
			} finally {
				activeHandlers.remove(SocketHandler.this);
			}
			System.err.println("DBG>Input handler for " + clientID + " has finished.");
		}
	}
}