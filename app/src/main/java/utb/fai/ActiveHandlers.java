package utb.fai;

import java.util.*;

public class ActiveHandlers {
    private static final long serialVersionUID = 1L;
    private HashSet<SocketHandler> activeHandlersSet = new HashSet<SocketHandler>();

    /**
     * Pošle zprávu všem aktivním klientům, kteří sdílejí s odesílatelem
     * alespoň jednu diskuzní místnost (kromě odesílatele samotného).
     */
    synchronized void sendMessageToRooms(SocketHandler sender, String message) {
        for (SocketHandler handler : activeHandlersSet) {
            if (handler != sender && handler.userName != null) {
                if (handler.sharesRoomWith(sender)) {
                    if (!handler.messages.offer(message)) {
                        System.err.printf("Client %s message queue is full, dropping the message!\n", handler.clientID);
                    }
                }
            }
        }
    }

    /**
     * Pošle soukromou zprávu konkrétnímu uživateli podle jeho jména.
     */
    synchronized boolean sendPrivateMessage(SocketHandler sender, String recipientName, String message) {
        for (SocketHandler handler : activeHandlersSet) {
            if (recipientName.equals(handler.userName)) {
                if (!handler.messages.offer(message)) {
                    System.err.printf("Client %s message queue is full, dropping the message!\n", handler.clientID);
                }
                return true;
            }
        }
        return false;
    }

    /**
     * Bezpečně nastaví jméno uživatele, pokud neobsahuje mezery a není už obsazené.
     */
    synchronized boolean setUserName(SocketHandler requester, String newName) {
        if (newName == null || newName.isEmpty() || newName.matches(".*\\s.*")) {
            return false;
        }
        for (SocketHandler handler : activeHandlersSet) {
            if (handler != requester && newName.equals(handler.userName)) {
                return false;
            }
        }
        requester.userName = newName;
        return true;
    }

    synchronized boolean add(SocketHandler handler) {
        return activeHandlersSet.add(handler);
    }

    synchronized boolean remove(SocketHandler handler) {
        return activeHandlersSet.remove(handler);
    }
}