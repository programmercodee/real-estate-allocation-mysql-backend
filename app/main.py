from fastapi import (
    FastAPI,
    Depends,
    HTTPException,
    WebSocket,
    WebSocketDisconnect,
    BackgroundTasks,
)
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy.orm import Session
from typing import List, Dict, Any, Set
import json
import time
import asyncio
from datetime import datetime
from contextlib import asynccontextmanager

from app.database import get_db, create_tables
from app.models import Customer, Unit, Tower, PreAllocation, Floor
from app.redis_client import RedisClient
from app.sample_data import create_sample_data


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    print("🚀 Starting Real Estate Allocation System...")
    create_tables()

    db = next(get_db())
    try:
        if db.query(Tower).count() == 0:
            print("📊 Creating sample data...")
            create_sample_data()
        else:
            print("✅ Sample data already exists")
    except Exception as e:
        print(f"❌ Error checking/creating sample data: {e}")
    finally:
        db.close()

    # Start background timer sync task
    asyncio.create_task(timer_sync_background())
    print("✅ Background timer sync started")

    yield

    # Shutdown
    print("🛑 Shutting down Real Estate Allocation System...")


app = FastAPI(title="Real Estate Allocation System", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

redis_client = RedisClient()


# WEBSOCKET ROOM MANAGEMENT
class WebSocketConnectionManager:
    def __init__(self):
        # Store connections by customer_id and unit_id (rooms)
        self.customer_connections: Dict[int, WebSocket] = {}
        self.unit_rooms: Dict[int, Set[int]] = {}  # unit_id -> set of customer_ids
        self.connection_states: Dict[int, str] = {}  # customer_id -> state
        self.last_heartbeat: Dict[int, float] = {}  # customer_id -> timestamp

    async def connect_customer(
        self, customer_id: int, unit_id: int, websocket: WebSocket
    ):
        """Connect customer with improved deduplication and state management"""
        await websocket.accept()

        # 🔥 IMPROVED CONNECTION DEDUPLICATION
        if customer_id in self.customer_connections:
            try:
                old_ws = self.customer_connections[customer_id]
                if old_ws != websocket:  # Only close if different WebSocket
                    print(
                        f"🔄 Replacing existing connection for customer {customer_id}"
                    )
                    await old_ws.close(1000, "New connection established")
                    await asyncio.sleep(0.1)  # Small delay for cleanup
            except Exception as e:
                print(f"⚠️ Error closing old connection: {e}")

        # Set new connection
        self.customer_connections[customer_id] = websocket
        self.connection_states[customer_id] = "connected"
        self.last_heartbeat[customer_id] = time.time()

        # Add customer to unit room
        if unit_id not in self.unit_rooms:
            self.unit_rooms[unit_id] = set()
        self.unit_rooms[unit_id].add(customer_id)

        print(f"✅ Customer {customer_id} connected to unit {unit_id} room")

        # Send room info with current member count
        room_size = len(self.unit_rooms[unit_id])
        success = await self.send_to_customer(
            customer_id,
            {"type": "room_joined", "unit_id": unit_id, "room_members": room_size},
        )

        if success:
            print(f"📨 Room joined message sent to customer {customer_id}")
        else:
            print(f"❌ Failed to send room joined message to customer {customer_id}")

        # 🔥 Notify all other room members about new member
        notified = await self.broadcast_to_unit_room(
            unit_id,
            {
                "type": "room_member_joined",
                "room_members": room_size,
                "message": f"Room now has {room_size} connected members",
            },
            exclude_customer=customer_id,
        )

        print(f"📡 Room member joined broadcast: {notified} customers notified")

    def disconnect_customer(self, customer_id: int, unit_id: int = None):
        """Enhanced disconnect with grace period for reconnection"""
        print(f"🔄 Disconnecting customer {customer_id}")

        # Update connection state but don't immediately remove
        self.connection_states[customer_id] = "disconnecting"

        # Remove connection reference
        if customer_id in self.customer_connections:
            del self.customer_connections[customer_id]

        # 🔥 ADD GRACE PERIOD - Don't immediately remove from rooms
        if unit_id and unit_id in self.unit_rooms:
            # Schedule removal after grace period (10 seconds)
            asyncio.create_task(self._schedule_room_removal(customer_id, unit_id))
        else:
            # Clean up immediately if no unit_id
            self._cleanup_dead_connection(customer_id)

        print(f"❌ Customer {customer_id} disconnected (grace period active)")

    async def _schedule_room_removal(self, customer_id: int, unit_id: int):
        """Schedule room removal after grace period"""
        await asyncio.sleep(10)  # 10 second grace period

        # Check if customer reconnected during grace period
        if customer_id in self.customer_connections:
            print(f"✅ Customer {customer_id} reconnected during grace period")
            return

        # Remove from room after grace period
        if unit_id in self.unit_rooms:
            self.unit_rooms[unit_id].discard(customer_id)
            room_size = len(self.unit_rooms[unit_id])

            if room_size == 0:
                del self.unit_rooms[unit_id]
                print(f"🗑️ Empty room {unit_id} deleted after grace period")
            else:
                # Notify remaining members
                await self._notify_member_left(unit_id, room_size)

        # Final cleanup
        self._cleanup_dead_connection(customer_id)
        print(
            f"🗑️ Customer {customer_id} removed from room {unit_id} after grace period"
        )

    async def _notify_member_left(self, unit_id: int, room_size: int):
        """Helper to notify about member leaving"""
        try:
            notified = await self.broadcast_to_unit_room(
                unit_id,
                {
                    "type": "room_member_left",
                    "room_members": room_size,
                    "message": f"Room now has {room_size} connected members",
                },
            )
            print(f"📡 Member left broadcast: {notified} customers notified")
        except Exception as e:
            print(f"❌ Error notifying member left: {e}")

    async def send_to_customer(self, customer_id: int, message: Dict) -> bool:
        """Enhanced send with connection validation"""
        if customer_id not in self.customer_connections:
            print(f"⚠️ No connection found for customer {customer_id}")
            return False

        websocket = self.customer_connections[customer_id]

        try:
            # Check WebSocket state
            if websocket.client_state.name != "CONNECTED":
                print(
                    f"⚠️ WebSocket not connected for customer {customer_id}: {websocket.client_state.name}"
                )
                self._cleanup_dead_connection(customer_id)
                return False

            # Add timestamp and customer_id to message
            message["timestamp"] = int(time.time())
            message["to_customer"] = customer_id

            await websocket.send_text(json.dumps(message))

            # Update last heartbeat
            self.last_heartbeat[customer_id] = time.time()

            return True

        except Exception as e:
            print(f"❌ Failed to send to customer {customer_id}: {e}")
            self._cleanup_dead_connection(customer_id)
            return False

    def _cleanup_dead_connection(self, customer_id: int):
        """Clean up dead connection"""
        try:
            if customer_id in self.customer_connections:
                del self.customer_connections[customer_id]
            if customer_id in self.connection_states:
                del self.connection_states[customer_id]
            if customer_id in self.last_heartbeat:
                del self.last_heartbeat[customer_id]
            print(f"🗑️ Cleaned up dead connection for customer {customer_id}")
        except Exception as e:
            print(f"❌ Error cleaning up connection: {e}")

    async def broadcast_to_unit_room(
        self, unit_id: int, message: Dict, exclude_customer: int = None
    ) -> int:
        """Enhanced broadcast with better error handling and success tracking"""
        if unit_id not in self.unit_rooms:
            print(f"⚠️ No room found for unit {unit_id}")
            return 0

        message["unit_id"] = unit_id
        message["timestamp"] = int(time.time())

        target_customers = list(self.unit_rooms[unit_id])
        if exclude_customer:
            target_customers = [
                cid for cid in target_customers if cid != exclude_customer
            ]

        print(
            f"📡 Broadcasting to unit {unit_id}: {len(target_customers)} target customers"
        )

        dead_connections = []
        success_count = 0

        # Send to each customer with individual error handling
        for customer_id in target_customers:
            try:
                if await self.send_to_customer(customer_id, message.copy()):
                    success_count += 1
                    print(f"  ✅ Sent to customer {customer_id}")
                else:
                    dead_connections.append(customer_id)
                    print(f"  ❌ Failed to send to customer {customer_id}")
            except Exception as e:
                print(f"  ❌ Error sending to customer {customer_id}: {e}")
                dead_connections.append(customer_id)

        # Clean up dead connections
        for customer_id in dead_connections:
            self.unit_rooms[unit_id].discard(customer_id)
            self._cleanup_dead_connection(customer_id)

        print(
            f"📡 Broadcast to unit {unit_id}: {success_count}/{len(target_customers)} customers reached"
        )

        # Clean up empty room
        if len(self.unit_rooms[unit_id]) == 0:
            del self.unit_rooms[unit_id]
            print(f"🗑️ Empty room {unit_id} deleted after broadcast")

        return success_count

    async def health_check(self):
        """Periodic health check for connections"""
        current_time = time.time()
        stale_connections = []

        for customer_id, last_heartbeat in self.last_heartbeat.items():
            if current_time - last_heartbeat > 60:  # 60 seconds timeout
                stale_connections.append(customer_id)

        for customer_id in stale_connections:
            print(f"💀 Removing stale connection for customer {customer_id}")
            self._cleanup_dead_connection(customer_id)

            # Remove from all rooms
            for unit_id, customers in self.unit_rooms.items():
                customers.discard(customer_id)

    def get_connection_stats(self):
        """Get connection statistics"""
        return {
            "active_connections": len(self.customer_connections),
            "active_rooms": len(self.unit_rooms),
            "total_room_members": sum(
                len(customers) for customers in self.unit_rooms.values()
            ),
        }


manager = WebSocketConnectionManager()


# BACKGROUND TASK FOR TIMER SYNC
async def timer_sync_background():
    """Background task to sync timers and perform health checks"""
    while True:
        try:
            # Sync active timers
            active_timers = redis_client.get_all_active_group_timers()
            current_time = int(time.time())

            for timer in active_timers:
                unit_id = timer["unit_id"]
                remaining_time = timer["expire_time"] - current_time

                if remaining_time > 0:
                    # Broadcast timer update to all group members
                    success_count = await manager.broadcast_to_unit_room(
                        unit_id,
                        {
                            "type": "timer_sync",
                            "remaining_time": remaining_time,
                            "expire_time": timer["expire_time"],
                            "status": "active",
                        },
                    )

                    if success_count == 0:
                        print(f"⚠️ Timer sync: No customers reached for unit {unit_id}")
                else:
                    # Timer expired
                    redis_client.delete_group_timer(unit_id)
                    await manager.broadcast_to_unit_room(
                        unit_id,
                        {
                            "type": "timer_expired",
                            "message": "Time's up! Unit will be assigned to dummy user.",
                        },
                    )

            # Perform health check every 30 seconds
            if int(current_time) % 30 == 0:
                await manager.health_check()
                stats = manager.get_connection_stats()
                print(
                    f"📊 Connection stats: {stats['active_connections']} connections, {stats['active_rooms']} rooms"
                )

            await asyncio.sleep(1)  # Update every second for smooth countdown

        except Exception as e:
            print(f"❌ Timer sync error: {e}")
            await asyncio.sleep(5)


# Start background timer sync
@app.on_event("startup")
async def startup_event():
    print("🚀 Starting Real Estate Allocation System...")
    create_tables()

    db = next(get_db())
    try:
        if db.query(Tower).count() == 0:
            print("📊 Creating sample data...")
            create_sample_data()
        else:
            print("✅ Sample data already exists")
    except Exception as e:
        print(f"❌ Error checking/creating sample data: {e}")
    finally:
        db.close()

    # Start background timer sync task
    asyncio.create_task(timer_sync_background())
    print("✅ Background timer sync started")


@app.get("/")
async def root():
    return {"message": "Real Estate Allocation System API", "status": "running"}


# WEBSOCKET CONNECTION
@app.websocket("/ws/{customer_id}/{unit_id}")
async def websocket_endpoint(websocket: WebSocket, customer_id: int, unit_id: int):
    await manager.connect_customer(customer_id, unit_id, websocket)

    try:
        while True:
            try:
                # Wait for message with timeout
                data = await asyncio.wait_for(websocket.receive_text(), timeout=30.0)
                message = json.loads(data)

                message_type = message.get("type")
                print(f"📨 Received {message_type} from customer {customer_id}")

                if message_type == "ping":
                    await websocket.send_text(
                        json.dumps({"type": "pong", "timestamp": int(time.time())})
                    )
                    print(f"🏓 Pong sent to customer {customer_id}")

                elif message_type == "heartbeat":
                    await websocket.send_text(json.dumps({"type": "heartbeat_ack"}))
                    manager.last_heartbeat[customer_id] = time.time()

                elif message_type == "connection_test":
                    # Test message for connection validation
                    await websocket.send_text(
                        json.dumps(
                            {
                                "type": "connection_test_ack",
                                "customer_id": customer_id,
                                "unit_id": unit_id,
                                "timestamp": int(time.time()),
                            }
                        )
                    )

            except asyncio.TimeoutError:
                # Send heartbeat
                try:
                    await websocket.send_text(
                        json.dumps({"type": "heartbeat", "timestamp": int(time.time())})
                    )
                except:
                    break  # Connection dead

            except json.JSONDecodeError as e:
                print(f"❌ JSON decode error from customer {customer_id}: {e}")
                continue

    except WebSocketDisconnect:
        print(f"🔌 WebSocket disconnect for customer {customer_id}")
    except Exception as e:
        print(f"❌ WebSocket error for customer {customer_id}: {e}")
    finally:
        manager.disconnect_customer(customer_id, unit_id)


@app.get("/api/connection-stats")
async def get_connection_stats():
    """Get WebSocket connection statistics"""
    stats = manager.get_connection_stats()
    return {
        "active_connections": stats["active_connections"],
        "active_rooms": stats["active_rooms"],
        "total_room_members": stats["total_room_members"],
        "room_details": {
            unit_id: list(customers)
            for unit_id, customers in manager.unit_rooms.items()
        },
    }


# LOGIN ENDPOINT (Updated to get unit_id for WebSocket)
@app.post("/api/login")
async def customer_login(data: Dict[str, str], db: Session = Depends(get_db)):
    """Customer authentication with GHNG number"""
    ghng_number = data.get("ghng_number")

    if not ghng_number:
        raise HTTPException(status_code=400, detail="GHNG number required")

    try:
        customer = (
            db.query(Customer).filter(Customer.ghng_number == ghng_number).first()
        )
        if not customer:
            raise HTTPException(status_code=404, detail="Customer not found")

        pre_allocation = (
            db.query(PreAllocation)
            .filter(
                PreAllocation.customer_id == customer.id,
                PreAllocation.status == "active",
            )
            .first()
        )

        if not pre_allocation:
            raise HTTPException(
                status_code=404, detail="No active pre-allocation found"
            )

        unit_query = (
            db.query(Unit, Tower, Floor)
            .select_from(Unit)
            .join(Tower, Unit.tower_id == Tower.id)
            .join(Floor, Unit.floor_id == Floor.id)
            .filter(Unit.id == pre_allocation.unit_id)
            .first()
        )

        if not unit_query:
            raise HTTPException(status_code=404, detail="Unit not found")

        unit, tower, floor = unit_query

        # Get all competition for this unit
        competitors = (
            db.query(Customer, PreAllocation)
            .select_from(Customer)
            .join(PreAllocation, Customer.id == PreAllocation.customer_id)
            .filter(PreAllocation.unit_id == unit.id, PreAllocation.status == "active")
            .all()
        )

        # Cache unit groups in Redis
        customer_ids = [comp[0].id for comp in competitors]
        redis_client.cache_unit_groups(unit.id, customer_ids)

        # Check if there's an active group timer
        active_timer = redis_client.get_group_timer(unit.id)
        timer_info = None
        if active_timer:
            current_time = int(time.time())
            if current_time < active_timer["expire_time"]:
                timer_info = {
                    "active": True,
                    "remaining_time": active_timer["expire_time"] - current_time,
                    "expire_time": active_timer["expire_time"],
                }

        print(f"🔐 Customer {ghng_number} logged in - Unit: {unit.unit_code}")

        return {
            "success": True,
            "customer": {
                "id": customer.id,
                "ghng_number": customer.ghng_number,
                "name": customer.customer_name,
                "email": customer.email,
                "status": customer.status,
            },
            "unit": {
                "id": unit.id,
                "unit_code": unit.unit_code,
                "tower_name": tower.tower_name,
                "floor_number": floor.floor_number,
                "band": floor.band,
                "unit_number": unit.unit_number,
                "size_sqft": float(unit.size_sqft),
                "price": float(unit.base_price),
            },
            "competition": [
                {
                    "customer_id": comp_customer.id,
                    "customer_name": comp_customer.customer_name,
                    "ghng_number": comp_customer.ghng_number,
                    "group_position": comp_pre_alloc.group_position,
                }
                for comp_customer, comp_pre_alloc in competitors
            ],
            "group_position": pre_allocation.group_position,
            "timer_info": timer_info,
            "websocket_url": f"ws://localhost:8000/ws/{customer.id}/{unit.id}",
        }

    except HTTPException:
        raise
    except Exception as e:
        print(f"❌ Login error: {e}")
        raise HTTPException(status_code=500, detail=f"Internal server error: {str(e)}")


# GROUP TIMER START (NEW)
@app.post("/api/start-group-timer")
async def start_group_timer(data: Dict[str, int], db: Session = Depends(get_db)):
    """Start 2-minute shared timer with database logging"""
    customer_id = data.get("customer_id")
    unit_id = data.get("unit_id")

    if not customer_id or not unit_id:
        raise HTTPException(status_code=400, detail="Customer ID and Unit ID required")

    try:
        # Check if timer already exists
        existing_timer = redis_client.get_group_timer(unit_id)
        if existing_timer:
            current_time = int(time.time())
            if current_time < existing_timer["expire_time"]:
                remaining_time = existing_timer["expire_time"] - current_time
                return {
                    "success": True,
                    "message": "Timer already active",
                    "remaining_time": remaining_time,
                    "expire_time": existing_timer["expire_time"],
                }

        # Verify customer has pre-allocation
        pre_allocation = (
            db.query(PreAllocation)
            .filter(
                PreAllocation.customer_id == customer_id,
                PreAllocation.unit_id == unit_id,
                PreAllocation.status == "active",
            )
            .first()
        )

        if not pre_allocation:
            raise HTTPException(
                status_code=404, detail="No active pre-allocation found"
            )

        # Get all customers for this unit
        customer_ids = redis_client.get_unit_groups(unit_id)
        if not customer_ids:
            customer_ids = [customer_id]

        # Start 2-minute group timer
        redis_client.set_group_timer(unit_id, customer_ids, duration_seconds=120)

        # 📝 LOG BOOKING START
        log_booking_start(db, customer_id, unit_id)

        current_time = int(time.time())
        expire_time = current_time + 120

        print(f"⏰ GROUP TIMER started for unit {unit_id} by customer {customer_id}")

        # Broadcast timer start to all group members
        await manager.broadcast_to_unit_room(
            unit_id,
            {
                "type": "group_timer_started",
                "started_by_customer": customer_id,
                "duration": 120,
                "expire_time": expire_time,
                "message": "Timer started! All group members can now compete for 2 minutes.",
            },
        )

        return {
            "success": True,
            "expire_time": expire_time,
            "remaining_time": 120,
            "message": "Group timer started for all competitors",
        }

    except HTTPException:
        raise
    except Exception as e:
        print(f"❌ Start group timer error: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# PAYMENT PROCESSING WITH 10-SECOND SHUFFLE
@app.post("/api/process-payment")
async def process_payment(
    data: Dict[str, int],
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
):
    """Process payment with comprehensive logging"""
    customer_id = data.get("customer_id")
    unit_id = data.get("unit_id")

    if not customer_id or not unit_id:
        raise HTTPException(status_code=400, detail="Customer ID and Unit ID required")

    try:
        print(f"💳 Processing payment for customer {customer_id}, unit {unit_id}")

        # Check if group timer is active
        group_timer = redis_client.get_group_timer(unit_id)
        if not group_timer:
            return {"success": False, "message": "No active group timer found"}

        current_time = int(time.time())
        if current_time >= group_timer["expire_time"]:
            return {"success": False, "message": "Group timer expired"}

        # Get unit price for logging
        unit = db.query(Unit).filter(Unit.id == unit_id).first()
        unit_price = float(unit.base_price) if unit else 0.0

        # Simulate payment processing
        print("🔄 Processing payment...")
        await asyncio.sleep(2)

        # Update unit and customer status
        if unit:
            unit.status = "allocated"

        customer = db.query(Customer).filter(Customer.id == customer_id).first()
        if customer:
            customer.status = "allocated"

        pre_allocation = (
            db.query(PreAllocation)
            .filter(
                PreAllocation.customer_id == customer_id,
                PreAllocation.unit_id == unit_id,
            )
            .first()
        )
        if pre_allocation:
            pre_allocation.status = "converted"

        db.commit()

        # 📝 LOG ALLOCATION
        log_allocation(db, customer_id, unit_id, unit_price)

        # Remove group timer
        redis_client.delete_group_timer(unit_id)

        # Get affected customers for shuffle
        affected_customer_ids = [
            cid for cid in group_timer["customer_ids"] if cid != customer_id
        ]

        # Set 10-second shuffle countdown
        redis_client.set_shuffle_countdown(
            unit_id, affected_customer_ids, countdown_seconds=10
        )

        # Notify winner
        await manager.send_to_customer(
            customer_id,
            {
                "type": "payment_success",
                "message": "Congratulations! Unit allocated successfully!",
                "unit_code": unit.unit_code if unit else f"Unit {unit_id}",
            },
        )

        # Notify other group members
        await manager.broadcast_to_unit_room(
            unit_id,
            {
                "type": "payment_completed_by_competitor",
                "winner_customer_id": customer_id,
                "message": "Another customer secured this unit. You will be moved in 10 seconds.",
                "shuffle_countdown": 10,
            },
            exclude_customer=customer_id,
        )

        # Schedule shuffle
        background_tasks.add_task(
            execute_shuffle_after_delay, unit_id, affected_customer_ids, db
        )

        print(
            f"✅ Payment successful - Unit {unit_id} allocated to customer {customer_id}"
        )

        return {"success": True, "message": "Unit allocated successfully"}

    except Exception as e:
        db.rollback()
        print(f"❌ Payment error: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# SHUFFLE EXECUTION (Background Task)
async def execute_shuffle_after_delay(
    unit_id: int, affected_customer_ids: List[int], db: Session
):
    """Execute customer shuffle with COMPLETE group synchronization"""
    try:
        # Countdown from 10 to 0
        for remaining in range(10, 0, -1):
            await manager.broadcast_to_unit_room(
                unit_id,
                {
                    "type": "shuffle_countdown",
                    "remaining_seconds": remaining,
                    "message": f"Moving to new unit in {remaining} seconds...",
                },
            )
            await asyncio.sleep(1)

        # Execute shuffle
        await manager.broadcast_to_unit_room(
            unit_id,
            {"type": "shuffle_starting", "message": "Moving you to new units now..."},
        )

        db_session = next(get_db())
        try:
            shuffled_customers = []
            affected_units = set()  # Track all units that need group refresh

            for customer_id in affected_customer_ids:
                # Find next available unit
                next_unit = find_next_available_unit(db_session, unit_id, "")

                if next_unit:
                    # Update pre-allocation
                    pre_alloc = (
                        db_session.query(PreAllocation)
                        .filter(
                            PreAllocation.customer_id == customer_id,
                            PreAllocation.unit_id == unit_id,
                        )
                        .first()
                    )

                    if pre_alloc:
                        old_unit_id = pre_alloc.unit_id
                        pre_alloc.unit_id = next_unit.id
                        pre_alloc.status = "active"
                        pre_alloc.pre_allocated_at = datetime.now()

                    customer = (
                        db_session.query(Customer)
                        .filter(Customer.id == customer_id)
                        .first()
                    )
                    if customer:
                        customer.status = "pre_allocated"

                    # Track affected units for group refresh
                    affected_units.add(next_unit.id)

                    # Get complete updated info for this customer
                    updated_info = await get_complete_customer_info(
                        customer_id, db_session
                    )

                    shuffled_customers.append(
                        {
                            "customer_id": customer_id,
                            "old_unit_id": unit_id,
                            "new_unit_id": next_unit.id,
                            "new_unit_code": next_unit.unit_code,
                            "updated_info": updated_info,
                        }
                    )

                    # Update Redis unit groups
                    await update_redis_unit_groups(next_unit.id, db_session)

                    log_customer_drop(db_session, customer_id, unit_id, next_unit.id)

                else:
                    # Handle no available units
                    shuffled_customers.append(
                        {
                            "customer_id": customer_id,
                            "old_unit_id": unit_id,
                            "new_unit_id": None,
                            "status": "dropped",
                        }
                    )
                    log_customer_drop(db_session, customer_id, unit_id, None)

            db_session.commit()

            # 🔥 Send seamless updates to shuffled customers
            for shuffled in shuffled_customers:
                if shuffled.get("updated_info"):
                    # 🔥 ENHANCED DATA STRUCTURE
                    complete_unit_info = shuffled["updated_info"]["unit"]
                    complete_competition = shuffled["updated_info"]["competition"]

                    print(
                        f"📤 Sending seamless update to customer {shuffled['customer_id']}:"
                    )
                    print(f"   🏠 New unit: {complete_unit_info['unit_code']}")
                    print(f"   👥 Competition: {len(complete_competition)} members")

                    await manager.send_to_customer(
                        shuffled["customer_id"],
                        {
                            "type": "shuffle_completed_seamless",
                            "customer_id": shuffled["customer_id"],
                            "customer": shuffled["updated_info"][
                                "customer"
                            ],  # Include customer info
                            "new_unit": complete_unit_info,  # Complete unit object
                            "new_competition": complete_competition,  # Complete competition array
                            "new_websocket_url": shuffled["updated_info"][
                                "websocket_url"
                            ],
                            "message": f"✅ Successfully moved to {shuffled['new_unit_code']}!",
                            "action": "seamless_update",
                            "debug_info": {
                                "old_unit": f"Unit {unit_id}",
                                "new_unit": shuffled["new_unit_code"],
                                "timestamp": datetime.now().isoformat(),
                            },
                        },
                    )

                    print(
                        f"✅ Seamless update sent to customer {shuffled['customer_id']}"
                    )

            # 🔥 REFRESH ALL CUSTOMERS IN AFFECTED UNITS
            for affected_unit_id in affected_units:
                await refresh_all_customers_in_unit(affected_unit_id, db_session)

            print(
                f"✅ Seamless shuffle completed for {len(shuffled_customers)} customers"
            )
            print(f"✅ Refreshed groups in {len(affected_units)} units")

        finally:
            db_session.close()

    except Exception as e:
        print(f"❌ Shuffle execution error: {e}")


async def update_redis_unit_groups(unit_id: int, db: Session):
    """Update Redis cache with current unit groups"""
    try:
        # Get all active customers for this unit
        active_customers = (
            db.query(Customer.id)
            .select_from(Customer)
            .join(PreAllocation, Customer.id == PreAllocation.customer_id)
            .filter(PreAllocation.unit_id == unit_id, PreAllocation.status == "active")
            .all()
        )

        customer_ids = [customer.id for customer in active_customers]
        redis_client.cache_unit_groups(unit_id, customer_ids)

        print(
            f"📊 Updated Redis groups for unit {unit_id}: {len(customer_ids)} customers"
        )

    except Exception as e:
        print(f"❌ Error updating Redis unit groups: {e}")


# 🔥 NEW: Refresh all customers in a unit with updated group info
async def refresh_all_customers_in_unit(unit_id: int, db: Session):
    """Send group refresh to all customers in a unit"""
    try:
        # Get all active customers in this unit
        customers_in_unit = (
            db.query(Customer, PreAllocation)
            .select_from(Customer)
            .join(PreAllocation, Customer.id == PreAllocation.customer_id)
            .filter(PreAllocation.unit_id == unit_id, PreAllocation.status == "active")
            .all()
        )

        # Get unit info
        unit_query = (
            db.query(Unit, Tower, Floor)
            .select_from(Unit)
            .join(Tower, Unit.tower_id == Tower.id)
            .join(Floor, Unit.floor_id == Floor.id)
            .filter(Unit.id == unit_id)
            .first()
        )

        if not unit_query:
            return

        unit, tower, floor = unit_query

        # Build complete competition list
        complete_competition = [
            {
                "customer_id": customer.id,
                "customer_name": customer.customer_name,
                "ghng_number": customer.ghng_number,
                "group_position": pre_alloc.group_position,
            }
            for customer, pre_alloc in customers_in_unit
        ]

        # Send group refresh to ALL customers in this unit
        for customer, pre_alloc in customers_in_unit:
            await manager.send_to_customer(
                customer.id,
                {
                    "type": "group_refreshed",
                    "unit_id": unit_id,
                    "updated_competition": complete_competition,
                    "room_members": len(complete_competition),
                    "message": f"Group updated! Now {len(complete_competition)} members in {unit.unit_code}",
                },
            )

        print(
            f"🔄 Sent group refresh to {len(customers_in_unit)} customers in unit {unit_id}"
        )

    except Exception as e:
        print(f"❌ Error refreshing unit group: {e}")


async def get_complete_customer_info(customer_id: int, db: Session):
    """Get COMPLETE customer info with ALL unit members"""
    try:
        # Get customer info
        customer = db.query(Customer).filter(Customer.id == customer_id).first()
        if not customer:
            return None

        # Get updated pre-allocation
        pre_allocation = (
            db.query(PreAllocation)
            .filter(
                PreAllocation.customer_id == customer_id,
                PreAllocation.status == "active",
            )
            .first()
        )

        if not pre_allocation:
            return None

        # Get updated unit info with tower and floor
        unit_query = (
            db.query(Unit, Tower, Floor)
            .select_from(Unit)
            .join(Tower, Unit.tower_id == Tower.id)
            .join(Floor, Unit.floor_id == Floor.id)
            .filter(Unit.id == pre_allocation.unit_id)
            .first()
        )

        if not unit_query:
            return None

        unit, tower, floor = unit_query

        # 🔥 Get ALL customers in this unit (not just previous competition)
        all_unit_customers = (
            db.query(Customer, PreAllocation)
            .select_from(Customer)
            .join(PreAllocation, Customer.id == PreAllocation.customer_id)
            .filter(PreAllocation.unit_id == unit.id, PreAllocation.status == "active")
            .order_by(PreAllocation.group_position)
            .all()
        )

        print(f"🔍 Found {len(all_unit_customers)} total customers in unit {unit.id}")

        return {
            "customer": {
                "id": customer.id,
                "ghng_number": customer.ghng_number,
                "name": customer.customer_name,
                "status": customer.status,
            },
            "unit": {
                "id": unit.id,
                "unit_code": unit.unit_code,
                "tower_name": tower.tower_name,
                "floor_number": floor.floor_number,
                "band": floor.band,
                "unit_number": unit.unit_number,
                "size_sqft": float(unit.size_sqft),
                "price": float(unit.base_price),
            },
            "competition": [
                {
                    "customer_id": comp_customer.id,
                    "customer_name": comp_customer.customer_name,
                    "ghng_number": comp_customer.ghng_number,
                    "group_position": comp_pre_alloc.group_position,
                }
                for comp_customer, comp_pre_alloc in all_unit_customers
            ],
            "group_position": pre_allocation.group_position,
            "websocket_url": f"ws://localhost:8000/ws/{customer_id}/{unit.id}",
        }

    except Exception as e:
        print(f"❌ Error getting complete customer info: {e}")
        return None


async def get_updated_customer_info(customer_id: int, db: Session):
    """Get updated customer and unit info after shuffle"""
    try:
        # Get updated pre-allocation
        pre_allocation = (
            db.query(PreAllocation)
            .filter(
                PreAllocation.customer_id == customer_id,
                PreAllocation.status == "active",
            )
            .first()
        )

        if not pre_allocation:
            return None

        # Get updated unit info
        unit_query = (
            db.query(Unit, Tower, Floor)
            .select_from(Unit)
            .join(Tower, Unit.tower_id == Tower.id)
            .join(Floor, Unit.floor_id == Floor.id)
            .filter(Unit.id == pre_allocation.unit_id)
            .first()
        )

        if unit_query:
            unit, tower, floor = unit_query

            return {
                "unit": {
                    "id": unit.id,
                    "unit_code": unit.unit_code,
                    "tower_name": tower.tower_name,
                    "floor_number": floor.floor_number,
                    "band": floor.band,
                    "unit_number": unit.unit_number,
                    "size_sqft": float(unit.size_sqft),
                    "price": float(unit.base_price),
                },
                "websocket_url": f"ws://localhost:8000/ws/{customer_id}/{unit.id}",
            }

        return None

    except Exception as e:
        print(f"❌ Error getting updated customer info: {e}")
        return None


def log_booking_start(db: Session, customer_id: int, unit_id: int):
    """Log booking start in database"""
    try:
        # Check if Booking table exists, if not create records in admin_actions
        booking_record = {
            "customer_id": customer_id,
            "unit_id": unit_id,
            "booking_start": datetime.now(),
            "status": "active",
            "timer_duration": 120,  # 2 minutes
        }

        # For now, log in admin_actions table until Booking table is created
        action_log = f"BOOKING_STARTED: Customer {customer_id} started 2-min timer for Unit {unit_id}"

        # You can create actual Booking record here if table exists
        print(f"📝 {action_log}")

    except Exception as e:
        print(f"❌ Error logging booking start: {e}")


def log_allocation(db: Session, customer_id: int, unit_id: int, payment_amount: float):
    """Log final allocation in database"""
    try:
        allocation_record = {
            "customer_id": customer_id,
            "unit_id": unit_id,
            "allocated_at": datetime.now(),
            "payment_amount": payment_amount,
            "allocation_type": "competitive_bidding",
            "status": "confirmed",
        }

        action_log = f"ALLOCATION_COMPLETED: Customer {customer_id} allocated Unit {unit_id} for ₹{payment_amount}"
        print(f"💰 {action_log}")

    except Exception as e:
        print(f"❌ Error logging allocation: {e}")


def log_customer_drop(
    db: Session, customer_id: int, old_unit_id: int, new_unit_id: int = None
):
    """Log customer drop/shuffle in database"""
    try:
        if new_unit_id:
            drop_log = f"CUSTOMER_SHUFFLED: Customer {customer_id} moved from Unit {old_unit_id} to Unit {new_unit_id}"
        else:
            drop_log = f"CUSTOMER_DROPPED: Customer {customer_id} dropped from Unit {old_unit_id} (no available units)"

        print(f"🔄 {drop_log}")

        # Store in drop_history table structure
        drop_record = {
            "customer_id": customer_id,
            "old_unit_id": old_unit_id,
            "new_unit_id": new_unit_id,
            "drop_reason": "competitor_won",
            "dropped_at": datetime.now(),
            "status": "completed" if new_unit_id else "no_alternative",
        }

    except Exception as e:
        print(f"❌ Error logging customer drop: {e}")


# Add these missing endpoints to your main.py


@app.get("/api/dashboard")
async def get_live_dashboard(db: Session = Depends(get_db)):
    """Get live dashboard with ALL floors and winner info"""

    try:
        # Check Redis cache first
        cached_data = redis_client.get_dashboard_cache()
        if cached_data:
            return cached_data

        # Query live data with explicit joins - SHOW ALL FLOORS
        towers = db.query(Tower).order_by(Tower.sequence_order).all()  # All towers
        dashboard_data = []

        for tower in towers:
            # Get ALL units for this tower (not just 20)
            units_query = (
                db.query(Unit, Floor)
                .select_from(Unit)
                .join(Floor, Unit.floor_id == Floor.id)
                .filter(Unit.tower_id == tower.id)
                .order_by(Floor.floor_number, Unit.unit_number)
                .all()
            )  # All units, ordered by floor

            tower_units = []
            for unit, floor in units_query:
                # Get pre-allocations for this unit with explicit join
                pre_allocations = (
                    db.query(PreAllocation, Customer)
                    .select_from(PreAllocation)
                    .join(Customer, PreAllocation.customer_id == Customer.id)
                    .filter(
                        PreAllocation.unit_id == unit.id,
                        PreAllocation.status.in_(
                            ["active", "converted"]
                        ),  # Include converted (winners)
                    )
                    .all()
                )

                # Separate winners and active competitors
                winner_info = None
                active_competitors = []

                for pre_alloc, customer in pre_allocations:
                    if (
                        pre_alloc.status == "converted"
                        and customer.status == "allocated"
                    ):
                        winner_info = {
                            "ghng_number": customer.ghng_number,
                            "name": customer.customer_name,
                            "allocated_at": (
                                pre_alloc.pre_allocated_at.isoformat()
                                if pre_alloc.pre_allocated_at
                                else None
                            ),
                        }
                    elif pre_alloc.status == "active":
                        active_competitors.append(
                            {
                                "ghng_number": customer.ghng_number,
                                "name": customer.customer_name,
                                "group_position": pre_alloc.group_position,
                                "status": customer.status,
                            }
                        )

                # Check for active group timer
                group_timer = redis_client.get_group_timer(unit.id)
                active_timer_info = None
                if group_timer:
                    current_time = int(time.time())
                    if current_time < group_timer["expire_time"]:
                        active_timer_info = {
                            "remaining_time": group_timer["expire_time"] - current_time,
                            "started_by": group_timer.get("started_by"),
                            "total_customers": len(group_timer.get("customer_ids", [])),
                        }

                # Build unit data with winner info
                unit_data = {
                    "unit_id": unit.id,
                    "unit_code": unit.unit_code,
                    "floor_number": floor.floor_number,
                    "band": floor.band,
                    "band_range": floor.band_range,
                    "size_sqft": float(unit.size_sqft),
                    "price": float(unit.base_price),
                    "status": unit.status,
                    "pre_allocated_customers": len(active_competitors),
                    "winner": winner_info,  # NEW: Winner information
                    "customers": active_competitors,  # Only active competitors
                    "active_timer": active_timer_info,
                }
                tower_units.append(unit_data)

            dashboard_data.append(
                {
                    "tower_id": tower.id,
                    "tower_name": tower.tower_name,
                    "tower_number": tower.tower_number,
                    "preference": tower.preference_category,
                    "rera_approved": tower.rera_approved,
                    "total_units": len(tower_units),
                    "units": tower_units,
                }
            )

        # Cache for 10 seconds (shorter for real-time updates)
        result = {
            "towers": dashboard_data,
            "last_updated": datetime.now().isoformat(),
            "total_units": sum(len(tower["units"]) for tower in dashboard_data),
        }
        redis_client.cache_dashboard_data(result)

        return result

    except Exception as e:
        print(f"❌ Dashboard error: {e}")
        raise HTTPException(
            status_code=500, detail=f"Failed to fetch dashboard: {str(e)}"
        )


# MISSING CUSTOMER STATUS ENDPOINT
@app.get("/api/customer-status/{customer_id}")
async def check_customer_status(customer_id: int, db: Session = Depends(get_db)):
    """Check if customer has been dropped and get updated info"""
    try:
        # Get current customer status
        customer = db.query(Customer).filter(Customer.id == customer_id).first()
        if not customer:
            raise HTTPException(status_code=404, detail="Customer not found")

        # Get current active pre-allocation
        pre_allocation = (
            db.query(PreAllocation)
            .filter(
                PreAllocation.customer_id == customer_id,
                PreAllocation.status == "active",
            )
            .first()
        )

        if not pre_allocation:
            return {
                "status_changed": True,
                "customer_status": customer.status,
                "message": "No active allocation found",
                "action": "refresh_login",
            }

        # Get updated unit info
        unit_query = (
            db.query(Unit, Tower, Floor)
            .select_from(Unit)
            .join(Tower, Unit.tower_id == Tower.id)
            .join(Floor, Unit.floor_id == Floor.id)
            .filter(Unit.id == pre_allocation.unit_id)
            .first()
        )

        if unit_query:
            unit, tower, floor = unit_query

            # Get competition for new unit
            competitors = (
                db.query(Customer, PreAllocation)
                .select_from(Customer)
                .join(PreAllocation, Customer.id == PreAllocation.customer_id)
                .filter(
                    PreAllocation.unit_id == unit.id, PreAllocation.status == "active"
                )
                .all()
            )

            # Check for active group timer
            group_timer = redis_client.get_group_timer(unit.id)
            timer_info = None
            if group_timer:
                current_time = int(time.time())
                if current_time < group_timer["expire_time"]:
                    timer_info = {
                        "active": True,
                        "remaining_time": group_timer["expire_time"] - current_time,
                        "expire_time": group_timer["expire_time"],
                    }

            return {
                "status_changed": True,
                "customer": {
                    "id": customer.id,
                    "ghng_number": customer.ghng_number,
                    "name": customer.customer_name,
                    "status": customer.status,
                },
                "unit": {
                    "id": unit.id,
                    "unit_code": unit.unit_code,
                    "tower_name": tower.tower_name,
                    "floor_number": floor.floor_number,
                    "band": floor.band,
                    "unit_number": unit.unit_number,
                    "size_sqft": float(unit.size_sqft),
                    "price": float(unit.base_price),
                },
                "competition": [
                    {
                        "customer_id": comp_customer.id,
                        "customer_name": comp_customer.customer_name,
                        "ghng_number": comp_customer.ghng_number,
                        "group_position": comp_pre_alloc.group_position,
                    }
                    for comp_customer, comp_pre_alloc in competitors
                ],
                "group_position": pre_allocation.group_position,
                "timer_info": timer_info,
                "websocket_url": f"ws://localhost:8000/ws/{customer.id}/{unit.id}",
                "message": "Customer status updated",
                "action": "update_ui",
            }

        return {"status_changed": False}

    except Exception as e:
        print(f"❌ Customer status check error: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# MISSING FIND NEXT AVAILABLE UNIT FUNCTION
def find_next_available_unit(
    db: Session, current_unit_id: int, customer_type: str = ""
):
    """Find next available unit following business allocation logic"""
    try:
        # Get current unit info
        current_unit_query = (
            db.query(Unit, Tower, Floor)
            .select_from(Unit)
            .join(Tower, Unit.tower_id == Tower.id)
            .join(Floor, Unit.floor_id == Floor.id)
            .filter(Unit.id == current_unit_id)
            .first()
        )

        if not current_unit_query:
            return None

        current_unit, current_tower, current_floor = current_unit_query

        print(f"🔍 Finding next unit for customer from {current_unit.unit_code}")
        print(
            f"   Current Tower: {current_tower.tower_name} (Sequence: {current_tower.sequence_order})"
        )
        print(f"   Current Band: {current_floor.band}")

        # 🔥 BUSINESS LOGIC: Priority order
        # 1. First check same tower, lower bands
        # 2. Then check next tower in sequence, starting from highest band

        # Step 1: Try lower bands in same tower
        next_unit = find_unit_in_same_tower_lower_bands(
            db, current_tower, current_floor.band
        )
        if next_unit:
            print(f"✅ Found in same tower: {next_unit.unit_code}")
            return next_unit

        # Step 2: Try next tower in preference sequence
        next_unit = find_unit_in_next_tower(db, current_tower.sequence_order)
        if next_unit:
            print(f"✅ Found in next tower: {next_unit.unit_code}")
            return next_unit

        print("❌ No available units found")
        return None

    except Exception as e:
        print(f"❌ Error finding next unit: {e}")
        return None


def find_unit_in_same_tower_lower_bands(
    db: Session, current_tower: Tower, current_band: str
) -> Unit:
    """Find available unit in same tower, lower bands"""

    # Band preference order (higher to lower)
    band_order = ["B5", "B4", "B3", "B1"]

    # Find current band index
    try:
        current_band_index = band_order.index(current_band)
        # Search in lower bands
        search_bands = band_order[current_band_index + 1 :]
    except ValueError:
        search_bands = ["B4", "B3", "B1"]  # Default if band not found

    print(f"🔄 Searching lower bands in {current_tower.tower_name}: {search_bands}")

    for band in search_bands:
        # Find floors in this band
        floors = (
            db.query(Floor)
            .filter(Floor.tower_id == current_tower.id, Floor.band == band)
            .order_by(Floor.floor_number.desc())
            .all()
        )  # Top to bottom

        for floor in floors:
            # Find available units in this floor (left to right)
            units = (
                db.query(Unit)
                .filter(Unit.floor_id == floor.id, Unit.status == "available")
                .order_by(Unit.unit_number.asc())
                .all()
            )

            for unit in units:
                # Check if unit has space (less than 10 customers)
                customer_count = (
                    db.query(PreAllocation)
                    .filter(
                        PreAllocation.unit_id == unit.id,
                        PreAllocation.status == "active",
                    )
                    .count()
                )

                if customer_count < 10:  # Business rule: max 10 customers per unit
                    print(
                        f"  ✅ Available: {unit.unit_code} (Band: {band}, Customers: {customer_count})"
                    )
                    return unit

    return None


def find_unit_in_next_tower(db: Session, current_sequence: int) -> Unit:
    """Find available unit in next tower based on sequence order"""

    # Get next towers in sequence order
    next_towers = (
        db.query(Tower)
        .filter(Tower.sequence_order > current_sequence)
        .order_by(Tower.sequence_order.asc())
        .all()
    )

    print(
        f"🏗️ Searching next towers: {[f'{t.tower_name}(seq:{t.sequence_order})' for t in next_towers]}"
    )

    for tower in next_towers:
        # Search from highest band to lowest
        band_order = ["B5", "B4", "B3", "B1"]

        for band in band_order:
            floors = (
                db.query(Floor)
                .filter(Floor.tower_id == tower.id, Floor.band == band)
                .order_by(Floor.floor_number.desc())
                .all()
            )

            for floor in floors:
                units = (
                    db.query(Unit)
                    .filter(Unit.floor_id == floor.id, Unit.status == "available")
                    .order_by(Unit.unit_number.asc())
                    .all()
                )

                for unit in units:
                    customer_count = (
                        db.query(PreAllocation)
                        .filter(
                            PreAllocation.unit_id == unit.id,
                            PreAllocation.status == "active",
                        )
                        .count()
                    )

                    if customer_count < 10:
                        print(
                            f"  ✅ Available in {tower.tower_name}: {unit.unit_code} (Customers: {customer_count})"
                        )
                        return unit

    return None


def get_next_preference_tower(
    db: Session, current_preference: str, current_sequence: int
) -> Tower:
    """Get next tower in sequence"""

    try:
        # First try next tower in same preference
        next_tower = (
            db.query(Tower)
            .filter(
                Tower.preference_category == current_preference,
                Tower.sequence_order > current_sequence,
            )
            .order_by(Tower.sequence_order)
            .first()
        )

        if next_tower:
            return next_tower

        # Move to next preference category
        preference_order = ["1st_preference", "2nd_preference", "3rd_preference"]

        try:
            current_pref_index = preference_order.index(current_preference)
            if current_pref_index < len(preference_order) - 1:
                next_preference = preference_order[current_pref_index + 1]
                return (
                    db.query(Tower)
                    .filter(Tower.preference_category == next_preference)
                    .order_by(Tower.sequence_order)
                    .first()
                )
        except (ValueError, IndexError):
            pass

        return None

    except Exception as e:
        print(f"❌ Get next preference tower error: {e}")
        return None


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")
