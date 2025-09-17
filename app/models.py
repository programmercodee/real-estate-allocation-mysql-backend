from sqlalchemy import Column, Integer, String, Boolean, DateTime, ForeignKey, JSON, TIMESTAMP, text, Numeric
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import relationship
import enum

Base = declarative_base()

class PreferenceCategory(enum.Enum):
    FIRST_PREFERENCE = "1st_preference"
    SECOND_PREFERENCE = "2nd_preference" 
    THIRD_PREFERENCE = "3rd_preference"

class BandType(enum.Enum):
    B5 = "B5"
    B4 = "B4"
    B3 = "B3"
    B2 = "B2"
    B1 = "B1"

class UnitStatus(enum.Enum):
    AVAILABLE = "available"
    PRE_ALLOCATED = "pre_allocated"
    ALLOCATED = "allocated"
    BLOCKED = "blocked"
    SOLD = "sold"

class UnitSize(enum.Enum):
    SIZE_322 = "322_sqft"
    SIZE_484 = "484_sqft"
    SIZE_621 = "621_sqft"

class UnitPosition(enum.Enum):
    LEFT = "left"
    CENTER_LEFT = "center_left"
    CENTER_RIGHT = "center_right"
    RIGHT = "right"

class CustomerStatus(enum.Enum):
    REGISTERED = "registered"
    PRE_ALLOCATED = "pre_allocated"
    ALLOCATED = "allocated"
    DROPPED = "dropped"
    CANCELLED = "cancelled"

class Tower(Base):
    __tablename__ = "towers"
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    tower_number = Column(Integer, nullable=False, unique=True)
    tower_name = Column(String(50), nullable=False)
    preference_category = Column(String(20), nullable=False)  # Using String instead of Enum
    sequence_order = Column(Integer, nullable=False)
    rera_approved = Column(Boolean, default=False)
    total_floors = Column(Integer, default=35)
    units_per_floor = Column(Integer, default=8)
    total_units = Column(Integer, default=247)
    created_at = Column(TIMESTAMP, server_default=text('CURRENT_TIMESTAMP'))
    
    # Relationships
    floors = relationship("Floor", back_populates="tower", cascade="all, delete-orphan")
    units = relationship("Unit", back_populates="tower", cascade="all, delete-orphan")

class Floor(Base):
    __tablename__ = "floors"
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    tower_id = Column(Integer, ForeignKey("towers.id"), nullable=False)
    floor_number = Column(Integer, nullable=False)
    band = Column(String(5), nullable=False)  # Using String instead of Enum
    band_range = Column(String(10), nullable=False)
    created_at = Column(TIMESTAMP, server_default=text('CURRENT_TIMESTAMP'))
    
    # Relationships
    tower = relationship("Tower", back_populates="floors")
    units = relationship("Unit", back_populates="floor", cascade="all, delete-orphan")

class Unit(Base):
    __tablename__ = "units"
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    unit_code = Column(String(20), nullable=False)
    tower_id = Column(Integer, ForeignKey("towers.id"), nullable=False)
    floor_id = Column(Integer, ForeignKey("floors.id"), nullable=False)
    unit_number = Column(Integer, nullable=False)
    unit_position = Column(String(15), nullable=False)  # Using String instead of Enum
    size_category = Column(String(10), nullable=False)  # Using String instead of Enum
    size_sqft = Column(Numeric(6,2), nullable=False)  # Using Numeric instead of Decimal
    base_price = Column(Numeric(12,2), nullable=False)  # Using Numeric instead of Decimal
    status = Column(String(15), default="available")  # Using String instead of Enum
    created_at = Column(TIMESTAMP, server_default=text('CURRENT_TIMESTAMP'))
    
    # Relationships
    tower = relationship("Tower", back_populates="units")
    floor = relationship("Floor", back_populates="units")
    pre_allocations = relationship("PreAllocation", back_populates="unit")

class Customer(Base):
    __tablename__ = "customers"
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    ghng_number = Column(String(20), nullable=False, unique=True)
    customer_name = Column(String(100), nullable=False)
    email = Column(String(100), nullable=False)
    phone = Column(String(15), nullable=False)
    registration_date = Column(DateTime, nullable=False)
    status = Column(String(15), default="registered")  # Using String instead of Enum
    created_at = Column(TIMESTAMP, server_default=text('CURRENT_TIMESTAMP'))
    
    # Relationships
    pre_allocations = relationship("PreAllocation", back_populates="customer")

class PreAllocation(Base):
    __tablename__ = "pre_allocations"
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    customer_id = Column(Integer, ForeignKey("customers.id"), nullable=False)
    unit_id = Column(Integer, ForeignKey("units.id"), nullable=False)
    group_position = Column(Integer, nullable=False)  # 1, 2, or 3
    allocation_type = Column(String(10), default="day_1")  # Using String instead of Enum
    pre_allocated_at = Column(DateTime, nullable=False)
    status = Column(String(15), default="active")  # Using String instead of Enum
    created_at = Column(TIMESTAMP, server_default=text('CURRENT_TIMESTAMP'))
    
    # Relationships
    customer = relationship("Customer", back_populates="pre_allocations")
    unit = relationship("Unit", back_populates="pre_allocations")
