from sqlalchemy.orm import Session
from app.models import Tower, Floor, Unit, Customer, PreAllocation
from app.database import SessionLocal
from datetime import datetime, timedelta
import random

# app/sample_data.py - ENHANCED WITH BUSINESS LOGIC


def create_sample_data():
    db = next(get_db())
    try:
        # Create towers with proper preference sequence
        towers_data = [
            # 1st Preference - RERA Approved
            {
                "id": 8,
                "tower_name": "Crest",
                "tower_number": 8,
                "preference_category": "1st_preference",
                "sequence_order": 1,
                "rera_approved": True,
            },
            {
                "id": 9,
                "tower_name": "Triumph",
                "tower_number": 9,
                "preference_category": "1st_preference",
                "sequence_order": 2,
                "rera_approved": True,
            },
            {
                "id": 10,
                "tower_name": "Crown",
                "tower_number": 10,
                "preference_category": "1st_preference",
                "sequence_order": 3,
                "rera_approved": True,
            },
            {
                "id": 13,
                "tower_name": "Prestige",
                "tower_number": 13,
                "preference_category": "1st_preference",
                "sequence_order": 4,
                "rera_approved": True,
            },
            # 2nd Preference - Not RERA Approved
            {
                "id": 16,
                "tower_name": "Fortune",
                "tower_number": 16,
                "preference_category": "2nd_preference",
                "sequence_order": 10,
                "rera_approved": False,
            },
            {
                "id": 17,
                "tower_name": "Bright",
                "tower_number": 17,
                "preference_category": "2nd_preference",
                "sequence_order": 11,
                "rera_approved": False,
            },
            # 3rd Preference - Not RERA Approved
            {
                "id": 1,
                "tower_name": "Dawn",
                "tower_number": 1,
                "preference_category": "3rd_preference",
                "sequence_order": 13,
                "rera_approved": False,
            },
        ]

        for tower_data in towers_data:
            existing_tower = (
                db.query(Tower).filter(Tower.id == tower_data["id"]).first()
            )
            if not existing_tower:
                tower = Tower(**tower_data)
                db.add(tower)

        # Create floors with proper band segmentation
        floors_data = [
            # Tower 8 (Crest) - 1st Priority
            {
                "id": 801,
                "tower_id": 8,
                "floor_number": 1,
                "band": "B1",
                "band_range": "1-14",
            },
            {
                "id": 803,
                "tower_id": 8,
                "floor_number": 3,
                "band": "B1",
                "band_range": "1-14",
            },
            {
                "id": 815,
                "tower_id": 8,
                "floor_number": 15,
                "band": "B3",
                "band_range": "15-21",
            },
            {
                "id": 825,
                "tower_id": 8,
                "floor_number": 25,
                "band": "B4",
                "band_range": "22-28",
            },
            {
                "id": 830,
                "tower_id": 8,
                "floor_number": 30,
                "band": "B5",
                "band_range": "29-35",
            },
            # Tower 9 (Triumph) - 2nd Priority
            {
                "id": 901,
                "tower_id": 9,
                "floor_number": 1,
                "band": "B1",
                "band_range": "1-14",
            },
            {
                "id": 912,
                "tower_id": 9,
                "floor_number": 12,
                "band": "B1",
                "band_range": "1-14",
            },
            {
                "id": 915,
                "tower_id": 9,
                "floor_number": 15,
                "band": "B3",
                "band_range": "15-21",
            },
            # Tower 10 (Crown) - 3rd Priority
            {
                "id": 1001,
                "tower_id": 10,
                "floor_number": 1,
                "band": "B1",
                "band_range": "1-14",
            },
            {
                "id": 1002,
                "tower_id": 10,
                "floor_number": 2,
                "band": "B1",
                "band_range": "1-14",
            },
            {
                "id": 1003,
                "tower_id": 10,
                "floor_number": 3,
                "band": "B1",
                "band_range": "1-14",
            },
        ]

        for floor_data in floors_data:
            existing_floor = (
                db.query(Floor).filter(Floor.id == floor_data["id"]).first()
            )
            if not existing_floor:
                floor = Floor(**floor_data)
                db.add(floor)

        # Create units with proper sequencing
        units_data = [
            # 🔥 TOWER 8 (CREST) - HIGHEST PRIORITY UNITS
            {
                "id": 801,
                "tower_id": 8,
                "floor_id": 830,
                "unit_number": 1,
                "unit_code": "T8-F30-U01",
                "size_sqft": 621,
                "base_price": 8700000,
                "status": "available",
            },
            {
                "id": 802,
                "tower_id": 8,
                "floor_id": 830,
                "unit_number": 2,
                "unit_code": "T8-F30-U02",
                "size_sqft": 484,
                "base_price": 6800000,
                "status": "available",
            },
            {
                "id": 803,
                "tower_id": 8,
                "floor_id": 825,
                "unit_number": 1,
                "unit_code": "T8-F25-U01",
                "size_sqft": 621,
                "base_price": 8700000,
                "status": "available",
            },
            {
                "id": 804,
                "tower_id": 8,
                "floor_id": 825,
                "unit_number": 2,
                "unit_code": "T8-F25-U02",
                "size_sqft": 484,
                "base_price": 6800000,
                "status": "available",
            },
            {
                "id": 805,
                "tower_id": 8,
                "floor_id": 801,
                "unit_number": 5,
                "unit_code": "T8-F01-U05",
                "size_sqft": 621,
                "base_price": 8700000,
                "status": "allocated",
            },  # Already sold
            # Tower 9 (Triumph) - Fill after Tower 8
            {
                "id": 809,
                "tower_id": 9,
                "floor_id": 912,
                "unit_number": 1,
                "unit_code": "T9-F12-U01",
                "size_sqft": 621,
                "base_price": 8700000,
                "status": "available",
            },
            {
                "id": 835,
                "tower_id": 9,
                "floor_id": 915,
                "unit_number": 3,
                "unit_code": "T9-F15-U03",
                "size_sqft": 621,
                "base_price": 8700000,
                "status": "available",
            },
            {
                "id": 836,
                "tower_id": 9,
                "floor_id": 915,
                "unit_number": 4,
                "unit_code": "T9-F15-U04",
                "size_sqft": 322,
                "base_price": 4500000,
                "status": "available",
            },
            # Tower 10 (Crown) - Last priority
            {
                "id": 1001,
                "tower_id": 10,
                "floor_id": 1001,
                "unit_number": 1,
                "unit_code": "T10-F01-U01",
                "size_sqft": 621,
                "base_price": 8700000,
                "status": "available",
            },
        ]

        for unit_data in units_data:
            existing_unit = db.query(Unit).filter(Unit.id == unit_data["id"]).first()
            if not existing_unit:
                unit = Unit(**unit_data)
                db.add(unit)

        # 🔥 CREATE CUSTOMERS WITH PROPER TOWER 8 PRIORITY
        customers_data = [
            # Group 1: Tower 8 (Crest) - Unit T8-F30-U01 (ID: 801) - 4 customers for competition
            {
                "id": 1,
                "customer_name": "Customer 1",
                "ghng_number": "GHNG0001",
                "status": "pre_allocated",
            },
            {
                "id": 2,
                "customer_name": "Customer 2",
                "ghng_number": "GHNG0002",
                "status": "pre_allocated",
            },
            {
                "id": 3,
                "customer_name": "Customer 3",
                "ghng_number": "GHNG0003",
                "status": "pre_allocated",
            },
            {
                "id": 4,
                "customer_name": "Customer 4",
                "ghng_number": "GHNG0004",
                "status": "pre_allocated",
            },
            # Group 2: Tower 8 (Crest) - Unit T8-F30-U02 (ID: 802) - 3 customers
            {
                "id": 5,
                "customer_name": "Customer 5",
                "ghng_number": "GHNG0005",
                "status": "pre_allocated",
            },
            {
                "id": 6,
                "customer_name": "Customer 6",
                "ghng_number": "GHNG0006",
                "status": "pre_allocated",
            },
            {
                "id": 7,
                "customer_name": "Customer 7",
                "ghng_number": "GHNG0007",
                "status": "pre_allocated",
            },
            # Group 3: Tower 8 (Crest) - Unit T8-F25-U01 (ID: 803) - 3 customers
            {
                "id": 8,
                "customer_name": "Customer 8",
                "ghng_number": "GHNG0008",
                "status": "pre_allocated",
            },
            {
                "id": 9,
                "customer_name": "Customer 9",
                "ghng_number": "GHNG0009",
                "status": "pre_allocated",
            },
            {
                "id": 10,
                "customer_name": "Customer 10",
                "ghng_number": "GHNG0010",
                "status": "pre_allocated",
            },
            # Group 4: Tower 8 (Crest) - Unit T8-F25-U02 (ID: 804) - 3 customers
            {
                "id": 11,
                "customer_name": "Customer 11",
                "ghng_number": "GHNG0011",
                "status": "pre_allocated",
            },
            {
                "id": 12,
                "customer_name": "Customer 12",
                "ghng_number": "GHNG0012",
                "status": "pre_allocated",
            },
            {
                "id": 13,
                "customer_name": "Customer 13",
                "ghng_number": "GHNG0013",
                "status": "pre_allocated",
            },
            # Winner of T8-F01-U05
            {
                "id": 14,
                "customer_name": "Customer 14",
                "ghng_number": "GHNG0014",
                "status": "allocated",
            },
            # Groups for Tower 9 (only after Tower 8 is full)
            {
                "id": 17,
                "customer_name": "Customer 17",
                "ghng_number": "GHNG0017",
                "status": "pre_allocated",
            },
            {
                "id": 18,
                "customer_name": "Customer 18",
                "ghng_number": "GHNG0018",
                "status": "pre_allocated",
            },
            {
                "id": 19,
                "customer_name": "Customer 19",
                "ghng_number": "GHNG0019",
                "status": "pre_allocated",
            },  # Add 3rd member
        ]

        for customer_data in customers_data:
            existing_customer = (
                db.query(Customer).filter(Customer.id == customer_data["id"]).first()
            )
            if not existing_customer:
                customer = Customer(**customer_data)
                db.add(customer)

        # 🔥 PRE-ALLOCATIONS WITH TOWER 8 PRIORITY
        pre_allocations_data = [
            # Tower 8 (Crest) - Unit T8-F30-U01 (Highest priority)
            {"customer_id": 1, "unit_id": 801, "group_position": 1, "status": "active"},
            {"customer_id": 2, "unit_id": 801, "group_position": 2, "status": "active"},
            {"customer_id": 3, "unit_id": 801, "group_position": 3, "status": "active"},
            {"customer_id": 4, "unit_id": 801, "group_position": 4, "status": "active"},
            # Tower 8 (Crest) - Unit T8-F30-U02
            {"customer_id": 5, "unit_id": 802, "group_position": 1, "status": "active"},
            {"customer_id": 6, "unit_id": 802, "group_position": 2, "status": "active"},
            {"customer_id": 7, "unit_id": 802, "group_position": 3, "status": "active"},
            # Tower 8 (Crest) - Unit T8-F25-U01
            {"customer_id": 8, "unit_id": 803, "group_position": 1, "status": "active"},
            {"customer_id": 9, "unit_id": 803, "group_position": 2, "status": "active"},
            {
                "customer_id": 10,
                "unit_id": 803,
                "group_position": 3,
                "status": "active",
            },
            # Tower 8 (Crest) - Unit T8-F25-U02
            {
                "customer_id": 11,
                "unit_id": 804,
                "group_position": 1,
                "status": "active",
            },
            {
                "customer_id": 12,
                "unit_id": 804,
                "group_position": 2,
                "status": "active",
            },
            {
                "customer_id": 13,
                "unit_id": 804,
                "group_position": 3,
                "status": "active",
            },
            # Winner of T8-F01-U05 (already allocated)
            {
                "customer_id": 14,
                "unit_id": 805,
                "group_position": 1,
                "status": "converted",
            },
            # Tower 9 (Triumph) - Only after Tower 8 priority units
            {
                "customer_id": 17,
                "unit_id": 836,
                "group_position": 2,
                "status": "active",
            },
            {
                "customer_id": 18,
                "unit_id": 836,
                "group_position": 3,
                "status": "active",
            },
            {
                "customer_id": 19,
                "unit_id": 836,
                "group_position": 1,
                "status": "active",
            },  # Add 3rd member
        ]

        for pre_alloc_data in pre_allocations_data:
            existing_pre_alloc = (
                db.query(PreAllocation)
                .filter(
                    PreAllocation.customer_id == pre_alloc_data["customer_id"],
                    PreAllocation.unit_id == pre_alloc_data["unit_id"],
                )
                .first()
            )
            if not existing_pre_alloc:
                pre_allocation = PreAllocation(**pre_alloc_data)
                db.add(pre_allocation)

        db.commit()
        print("✅ Sample data created with business logic")

        # Print summary
        print("\n📊 ALLOCATION SUMMARY:")
        print("🏗️ Tower 8 (Crest) - 1st Preference:")
        print("   - T8-F30-U01: 4 customers (GHNG0001-0004)")
        print("   - T8-F30-U02: 3 customers (GHNG0005-0007)")
        print("   - T8-F25-U01: 3 customers (GHNG0008-0010)")
        print("   - T8-F25-U02: 3 customers (GHNG0011-0013)")
        print("   - T8-F01-U05: ALLOCATED (GHNG0014)")

        print("\n🏗️ Tower 9 (Triumph) - 2nd Preference:")
        print("   - T9-F15-U04: 3 customers (GHNG0017-0019)")

        print("\n✅ Business logic implemented:")
        print("   - Tower 8 gets priority allocation")
        print("   - Groups have 3+ customers each")
        print("   - Band segmentation: B5 > B4 > B3 > B1")

    except Exception as e:
        print(f"❌ Error creating sample data: {e}")
        db.rollback()
    finally:
        db.close()


if __name__ == "__main__":
    create_sample_data()
