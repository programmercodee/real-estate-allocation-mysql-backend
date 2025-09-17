import redis
import json
import os
import time
from typing import Dict, List, Any, Optional
from dotenv import load_dotenv

load_dotenv()

class RedisClient:
    def __init__(self):
        try:
            self.r = redis.Redis(
                host=os.getenv('REDIS_HOST', 'localhost'),
                port=int(os.getenv('REDIS_PORT', 6379)),
                db=int(os.getenv('REDIS_DB', 0)),
                password=os.getenv('REDIS_PASSWORD', None),
                decode_responses=True,
                socket_connect_timeout=5,
                socket_timeout=5
            )
            self.r.ping()
            print("✅ Redis connected successfully")
        except redis.ConnectionError:
            print("❌ Redis connection failed")
            self.r = None
    
    def _safe_execute(self, operation, *args, **kwargs):
        if self.r is None:
            return None
        try:
            return operation(*args, **kwargs)
        except Exception as e:
            print(f"Redis operation failed: {e}")
            return None
    
    # GROUP TIMER MANAGEMENT (NEW)
    def set_group_timer(self, unit_id: int, customer_ids: List[int], duration_seconds: int = 120):
        """Set shared group timer for all customers competing for same unit"""
        current_time = int(time.time())
        expire_time = current_time + duration_seconds
        
        timer_data = {
            "unit_id": unit_id,
            "customer_ids": customer_ids,
            "start_time": current_time,
            "expire_time": expire_time,
            "duration": duration_seconds,
            "status": "active",
            "started_by": customer_ids[0] if customer_ids else None
        }
        
        key = f"group_timer:unit:{unit_id}"
        return self._safe_execute(self.r.setex, key, duration_seconds + 10, json.dumps(timer_data))
    
    def get_group_timer(self, unit_id: int) -> Optional[Dict]:
        """Get group timer for unit"""
        key = f"group_timer:unit:{unit_id}"
        data = self._safe_execute(self.r.get, key)
        return json.loads(data) if data else None
    
    def delete_group_timer(self, unit_id: int):
        """Remove group timer"""
        key = f"group_timer:unit:{unit_id}"
        return self._safe_execute(self.r.delete, key)
    
    def get_all_active_group_timers(self) -> List[Dict]:
        """Get all active group timers"""
        keys = self._safe_execute(self.r.keys, "group_timer:unit:*") or []
        timers = []
        for key in keys:
            data = self._safe_execute(self.r.get, key)
            if data:
                timer_data = json.loads(data)
                current_time = int(time.time())
                if current_time < timer_data["expire_time"]:
                    timers.append(timer_data)
        return timers
    
    # UNIT GROUP MANAGEMENT
    def cache_unit_groups(self, unit_id: int, customer_ids: List[int]):
        key = f"unit_group:{unit_id}"
        return self._safe_execute(self.r.setex, key, 3600, json.dumps(customer_ids))
    
    def get_unit_groups(self, unit_id: int) -> List[int]:
        key = f"unit_group:{unit_id}"
        data = self._safe_execute(self.r.get, key)
        return json.loads(data) if data else []
    
    # SHUFFLE COUNTDOWN
    def set_shuffle_countdown(self, unit_id: int, affected_customers: List[int], countdown_seconds: int = 10):
        """Set countdown before shuffling customers"""
        current_time = int(time.time())
        shuffle_time = current_time + countdown_seconds
        
        shuffle_data = {
            "unit_id": unit_id,
            "affected_customers": affected_customers,
            "shuffle_time": shuffle_time,
            "countdown_seconds": countdown_seconds,
            "status": "countdown"
        }
        
        key = f"shuffle_countdown:unit:{unit_id}"
        return self._safe_execute(self.r.setex, key, countdown_seconds + 5, json.dumps(shuffle_data))
    
    def get_shuffle_countdown(self, unit_id: int) -> Optional[Dict]:
        key = f"shuffle_countdown:unit:{unit_id}"
        data = self._safe_execute(self.r.get, key)
        return json.loads(data) if data else None
    
    # SESSION & CACHE MANAGEMENT
    def set_customer_session(self, customer_id: int, session_data: Dict[str, Any]):
        key = f"session:customer:{customer_id}"
        return self._safe_execute(self.r.setex, key, 7200, json.dumps(session_data))
    
    def get_customer_session(self, customer_id: int) -> Optional[Dict]:
        key = f"session:customer:{customer_id}"
        data = self._safe_execute(self.r.get, key)
        return json.loads(data) if data else None
    
    def cache_dashboard_data(self, data: Dict[str, Any]):
        key = "dashboard:live_stats"
        return self._safe_execute(self.r.setex, key, 30, json.dumps(data))
    
    def get_dashboard_cache(self) -> Optional[Dict]:
        key = "dashboard:live_stats"
        data = self._safe_execute(self.r.get, key)
        return json.loads(data) if data else None
