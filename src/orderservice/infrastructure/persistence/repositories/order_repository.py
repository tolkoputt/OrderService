from uuid import UUID

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from orderservice.domain.entities.enums import OrderStatus
from orderservice.domain.entities.order import Order
from orderservice.infrastructure.persistence.models import OrderModel


class OrderRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    @staticmethod
    def _to_entity(model: OrderModel) -> Order:
        return Order(
            id=model.id,
            user_id=model.user_id,
            quantity=model.quantity,
            item_id=model.item_id,
            status=OrderStatus(model.status),
            created_at=model.created_at,
            updated_at=model.updated_at,
        )

    async def _get_model_by_id(self, order_id: UUID) -> OrderModel | None:
        stmt = select(OrderModel).where(OrderModel.id == order_id)
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def check_idemp(self, idemp_key: str) -> Order | None:
        stmt = select(OrderModel).where(OrderModel.idemp_key == idemp_key)
        result = await self._session.execute(stmt)
        check_idemp = result.scalar_one_or_none()
        if check_idemp:
            return self._to_entity(check_idemp)
        return None

    async def create(self, order: Order, idemp_key: str) -> Order:
        stmt = (
            insert(OrderModel)
            .values(
                id=order.id,
                idemp_key=idemp_key,
                user_id=order.user_id,
                quantity=order.quantity,
                item_id=order.item_id,
                status=order.status.value,
                created_at=order.created_at,
                updated_at=order.updated_at,
            )
            .on_conflict_do_nothing(index_elements=[OrderModel.id])
            .returning(OrderModel)
        )

        result = await self._session.execute(stmt)
        created_model = result.scalar_one_or_none()

        if created_model is not None:
            return self._to_entity(created_model)

        existing_model = await self._get_model_by_id(order.id)
        if existing_model is None:
            msg = f"Order {order.id} not found after conflict"
            raise RuntimeError(msg)

        return self._to_entity(existing_model)

    async def get(self, order_id: UUID) -> Order | None:
        res = await self._get_model_by_id(order_id)
        if res is not None:
            return self._to_entity(res)
        return None

    async def change_status(self, order: Order):
        db_order = await self._session.get(OrderModel, order.id)

        if not db_order:
            raise ValueError(f"Order {order.id} not found")

        db_order.status = order.status
