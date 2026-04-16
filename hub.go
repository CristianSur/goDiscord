package main

import (
	"encoding/json"
	"log"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const maxHistory = 200

// Message types
const (
	MsgChat         = "chat_message"
	MsgJoinChannel  = "join_channel"
	MsgCreateChan   = "create_channel"
	MsgDeleteChan   = "delete_channel"
	MsgChanList     = "channel_list"
	MsgUserUpdate   = "user_update"
	MsgUserList     = "user_list"
	MsgSystem       = "system"
	MsgHistory      = "history"
	MsgRTCOffer     = "rtc_offer"
	MsgRTCAnswer    = "rtc_answer"
	MsgRTCCandidate = "rtc_candidate"
	MsgCallJoin     = "call_join"
	MsgCallLeave    = "call_leave"
	MsgCallStatus   = "call_status"
	MsgRandomName   = "random_name"
	MsgTyping       = "typing"
)

type WSMessage struct {
	Type     string          `json:"type"`
	Content  string          `json:"content,omitempty"`
	Channel  string          `json:"channel,omitempty"`
	UserID   string          `json:"userId,omitempty"`
	UserName string          `json:"userName,omitempty"`
	TargetID string          `json:"targetId,omitempty"`
	Time     int64           `json:"timestamp,omitempty"`
	Data     json.RawMessage `json:"data,omitempty"`
}

type ChatMessage struct {
	ID       string `json:"id"`
	UserID   string `json:"userId"`
	UserName string `json:"userName"`
	Content  string `json:"content"`
	Channel  string `json:"channel"`
	Time     int64  `json:"timestamp"`
}

type ChannelInfo struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	UserCnt  int    `json:"userCount"`
	CallCnt  int    `json:"callCount"`
}

type UserInfo struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	InCall bool   `json:"inCall"`
}

type ChannelData struct {
	ID        string
	Name      string
	Messages  []ChatMessage
	CallPeers map[string]bool
}

type Client struct {
	id      string
	name    string
	conn    *websocket.Conn
	send    chan []byte
	hub     *Hub
	channel string
	mu      sync.Mutex
}

type Hub struct {
	mu       sync.RWMutex
	clients  map[string]*Client
	channels map[string]*ChannelData
}

func NewHub() *Hub {
	h := &Hub{
		clients:  make(map[string]*Client),
		channels: make(map[string]*ChannelData),
	}
	h.channels["general"] = &ChannelData{
		ID:        "general",
		Name:      "general",
		Messages:  make([]ChatMessage, 0),
		CallPeers: make(map[string]bool),
	}
	return h
}

func (h *Hub) Register(c *Client) {
	h.mu.Lock()
	h.clients[c.id] = c
	h.mu.Unlock()

	h.sendChannelList(c)
}

func (h *Hub) Unregister(c *Client) {
	h.mu.Lock()
	ch := c.channel
	delete(h.clients, c.id)

	// Remove from any call
	for _, cd := range h.channels {
		delete(cd.CallPeers, c.id)
	}
	h.mu.Unlock()

	close(c.send)

	if ch != "" {
		h.broadcastUserList(ch)
		h.broadcastCallStatus(ch)
		h.broadcastSystemMsg(ch, c.name+" left the channel")
	}
}

func (h *Hub) HandleMessage(c *Client, raw []byte) {
	var msg WSMessage
	if err := json.Unmarshal(raw, &msg); err != nil {
		log.Println("bad message:", err)
		return
	}
	msg.UserID = c.id
	msg.UserName = c.name

	switch msg.Type {
	case MsgUserUpdate:
		h.handleUserUpdate(c, msg)
	case MsgJoinChannel:
		h.handleJoinChannel(c, msg)
	case MsgChat:
		h.handleChat(c, msg)
	case MsgCreateChan:
		h.handleCreateChannel(c, msg)
	case MsgDeleteChan:
		h.handleDeleteChannel(c, msg)
	case MsgCallJoin:
		h.handleCallJoin(c, msg)
	case MsgCallLeave:
		h.handleCallLeave(c, msg)
	case MsgRTCOffer, MsgRTCAnswer, MsgRTCCandidate:
		h.handleRTCSignal(c, msg)
	case MsgRandomName:
		h.handleRandomName(c)
	case MsgTyping:
		h.handleTyping(c, msg)
	}
}

func (h *Hub) handleUserUpdate(c *Client, msg WSMessage) {
	if msg.UserName == "" {
		return
	}
	c.mu.Lock()
	oldName := c.name
	c.name = msg.UserName
	c.mu.Unlock()

	if c.channel != "" && oldName != msg.UserName {
		h.broadcastUserList(c.channel)
		h.broadcastSystemMsg(c.channel, oldName+" is now "+msg.UserName)
	}
}

func (h *Hub) handleJoinChannel(c *Client, msg WSMessage) {
	h.mu.RLock()
	_, exists := h.channels[msg.Channel]
	h.mu.RUnlock()
	if !exists {
		return
	}

	oldCh := c.channel

	// Leave call if in one
	if oldCh != "" {
		h.mu.Lock()
		if cd, ok := h.channels[oldCh]; ok {
			delete(cd.CallPeers, c.id)
		}
		h.mu.Unlock()
	}

	c.mu.Lock()
	c.channel = msg.Channel
	c.mu.Unlock()

	if oldCh != "" && oldCh != msg.Channel {
		h.broadcastUserList(oldCh)
		h.broadcastCallStatus(oldCh)
		h.broadcastSystemMsg(oldCh, c.name+" left the channel")
	}

	// Send history
	h.sendHistory(c, msg.Channel)
	h.broadcastUserList(msg.Channel)
	h.broadcastCallStatus(msg.Channel)
	if oldCh != msg.Channel {
		h.broadcastSystemMsg(msg.Channel, c.name+" joined the channel")
	}
}

func (h *Hub) handleChat(c *Client, msg WSMessage) {
	if c.channel == "" || msg.Content == "" {
		return
	}

	cm := ChatMessage{
		ID:       generateID(),
		UserID:   c.id,
		UserName: c.name,
		Content:  msg.Content,
		Channel:  c.channel,
		Time:     time.Now().UnixMilli(),
	}

	h.mu.Lock()
	if cd, ok := h.channels[c.channel]; ok {
		cd.Messages = append(cd.Messages, cm)
		if len(cd.Messages) > maxHistory {
			cd.Messages = cd.Messages[len(cd.Messages)-maxHistory:]
		}
	}
	h.mu.Unlock()

	data, _ := json.Marshal(cm)
	out := WSMessage{
		Type: MsgChat,
		Data: data,
	}
	h.broadcastToChannel(c.channel, out, "")
}

func (h *Hub) handleCreateChannel(c *Client, msg WSMessage) {
	name := msg.Content
	if name == "" {
		return
	}
	id := sanitizeID(name)
	if id == "" {
		return
	}

	h.mu.Lock()
	if _, exists := h.channels[id]; exists {
		h.mu.Unlock()
		return
	}
	h.channels[id] = &ChannelData{
		ID:        id,
		Name:      name,
		Messages:  make([]ChatMessage, 0),
		CallPeers: make(map[string]bool),
	}
	h.mu.Unlock()

	h.broadcastChannelList()
}

func (h *Hub) handleDeleteChannel(c *Client, msg WSMessage) {
	if msg.Channel == "general" {
		return
	}
	h.mu.Lock()
	delete(h.channels, msg.Channel)
	h.mu.Unlock()

	// Move users in that channel back to general
	h.mu.RLock()
	for _, cl := range h.clients {
		if cl.channel == msg.Channel {
			cl.mu.Lock()
			cl.channel = "general"
			cl.mu.Unlock()
			h.sendHistoryLocked(cl, "general")
		}
	}
	h.mu.RUnlock()

	h.broadcastChannelList()
	h.broadcastUserList("general")
}

func (h *Hub) handleCallJoin(c *Client, _ WSMessage) {
	if c.channel == "" {
		return
	}

	h.mu.Lock()
	cd, ok := h.channels[c.channel]
	if !ok {
		h.mu.Unlock()
		return
	}
	cd.CallPeers[c.id] = true
	h.mu.Unlock()

	h.broadcastCallStatus(c.channel)
	h.broadcastChannelList()
}

func (h *Hub) handleCallLeave(c *Client, _ WSMessage) {
	if c.channel == "" {
		return
	}

	h.mu.Lock()
	if cd, ok := h.channels[c.channel]; ok {
		delete(cd.CallPeers, c.id)
	}
	h.mu.Unlock()

	h.broadcastCallStatus(c.channel)
	h.broadcastChannelList()
}

func (h *Hub) handleRTCSignal(c *Client, msg WSMessage) {
	h.mu.RLock()
	target, ok := h.clients[msg.TargetID]
	h.mu.RUnlock()
	if !ok {
		return
	}

	fwd := WSMessage{
		Type:     msg.Type,
		UserID:   c.id,
		UserName: c.name,
		TargetID: msg.TargetID,
		Data:     msg.Data,
	}
	sendToClient(target, fwd)
}

func (h *Hub) handleRandomName(c *Client) {
	name := GenerateRandomName()
	c.mu.Lock()
	c.name = name
	c.mu.Unlock()

	resp := WSMessage{
		Type:     MsgRandomName,
		UserName: name,
	}
	sendToClient(c, resp)

	if c.channel != "" {
		h.broadcastUserList(c.channel)
	}
}

func (h *Hub) handleTyping(c *Client, msg WSMessage) {
	if c.channel == "" {
		return
	}
	out := WSMessage{
		Type:     MsgTyping,
		UserID:   c.id,
		UserName: c.name,
		Channel:  c.channel,
	}
	h.broadcastToChannel(c.channel, out, c.id)
}

// Broadcasting helpers

func (h *Hub) broadcastToChannel(channelID string, msg WSMessage, excludeID string) {
	data, err := json.Marshal(msg)
	if err != nil {
		return
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	for _, c := range h.clients {
		if c.channel == channelID && c.id != excludeID {
			select {
			case c.send <- data:
			default:
			}
		}
	}
}

func (h *Hub) sendChannelList(c *Client) {
	list := h.getChannelList()
	data, _ := json.Marshal(list)
	msg := WSMessage{Type: MsgChanList, Data: data}
	sendToClient(c, msg)
}

func (h *Hub) broadcastChannelList() {
	list := h.getChannelList()
	data, _ := json.Marshal(list)
	msg := WSMessage{Type: MsgChanList, Data: data}
	raw, _ := json.Marshal(msg)

	h.mu.RLock()
	defer h.mu.RUnlock()
	for _, c := range h.clients {
		select {
		case c.send <- raw:
		default:
		}
	}
}

func (h *Hub) getChannelList() []ChannelInfo {
	h.mu.RLock()
	defer h.mu.RUnlock()

	list := make([]ChannelInfo, 0, len(h.channels))
	for _, cd := range h.channels {
		userCnt := 0
		for _, c := range h.clients {
			if c.channel == cd.ID {
				userCnt++
			}
		}
		list = append(list, ChannelInfo{
			ID:      cd.ID,
			Name:    cd.Name,
			UserCnt: userCnt,
			CallCnt: len(cd.CallPeers),
		})
	}
	return list
}

func (h *Hub) broadcastUserList(channelID string) {
	users := h.getChannelUsers(channelID)
	data, _ := json.Marshal(users)
	msg := WSMessage{
		Type:    MsgUserList,
		Channel: channelID,
		Data:    data,
	}
	h.broadcastToChannel(channelID, msg, "")
}

func (h *Hub) getChannelUsers(channelID string) []UserInfo {
	h.mu.RLock()
	defer h.mu.RUnlock()

	var users []UserInfo
	cd := h.channels[channelID]
	for _, c := range h.clients {
		if c.channel == channelID {
			inCall := false
			if cd != nil {
				inCall = cd.CallPeers[c.id]
			}
			users = append(users, UserInfo{
				ID:     c.id,
				Name:   c.name,
				InCall: inCall,
			})
		}
	}
	return users
}

func (h *Hub) broadcastCallStatus(channelID string) {
	h.mu.RLock()
	cd, ok := h.channels[channelID]
	if !ok {
		h.mu.RUnlock()
		return
	}

	var peers []UserInfo
	for pid := range cd.CallPeers {
		if c, ok := h.clients[pid]; ok {
			peers = append(peers, UserInfo{ID: c.id, Name: c.name, InCall: true})
		}
	}
	h.mu.RUnlock()

	data, _ := json.Marshal(peers)
	msg := WSMessage{
		Type:    MsgCallStatus,
		Channel: channelID,
		Data:    data,
	}
	h.broadcastToChannel(channelID, msg, "")
}

func (h *Hub) sendHistory(c *Client, channelID string) {
	h.mu.RLock()
	h.sendHistoryLocked(c, channelID)
	h.mu.RUnlock()
}

func (h *Hub) sendHistoryLocked(c *Client, channelID string) {
	cd, ok := h.channels[channelID]
	if !ok {
		return
	}
	data, _ := json.Marshal(cd.Messages)
	msg := WSMessage{
		Type:    MsgHistory,
		Channel: channelID,
		Data:    data,
	}
	sendToClient(c, msg)
}

func (h *Hub) broadcastSystemMsg(channelID, content string) {
	msg := WSMessage{
		Type:    MsgSystem,
		Content: content,
		Channel: channelID,
		Time:    time.Now().UnixMilli(),
	}
	h.broadcastToChannel(channelID, msg, "")
}

func sendToClient(c *Client, msg WSMessage) {
	data, err := json.Marshal(msg)
	if err != nil {
		return
	}
	select {
	case c.send <- data:
	default:
	}
}
