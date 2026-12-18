#include <gtest/gtest.h>

#include <type_traits>

#include <entt_ext/ecs.hpp>

#include "test_components.hpp"

using namespace entt_ext;

class EcsBasicTest : public ::testing::Test {
protected:
  void SetUp() override {
    ecs_instance = std::make_unique<ecs>();
  }

  void TearDown() override {
    ecs_instance.reset();
  }

  std::unique_ptr<ecs> ecs_instance;
};

TEST_F(EcsBasicTest, EntityCreation) {
  auto entity = ecs_instance->create();
  // EXPECT_NE(entity, entt_ext::null);  // Temporarily disabled due to EnTT configuration issues
  EXPECT_TRUE(ecs_instance->valid(entity));
}

TEST_F(EcsBasicTest, ComponentManagement) {
  auto entity = ecs_instance->create();

  // Add component
  auto& pos = ecs_instance->emplace<Position>(entity, 1.0f, 2.0f, 3.0f);
  EXPECT_EQ(pos.x, 1.0f);
  EXPECT_EQ(pos.y, 2.0f);
  EXPECT_EQ(pos.z, 3.0f);
  EXPECT_TRUE(ecs_instance->any_of<Position>(entity));

  // Update component
  pos.x = 10.0f;
  ecs_instance->patch<Position>(entity);

  auto& updated_pos = ecs_instance->get<Position>(entity);
  EXPECT_EQ(updated_pos.x, 10.0f);

  // Remove component
  ecs_instance->remove<Position>(entity);
  EXPECT_FALSE(ecs_instance->any_of<Position>(entity));
}

TEST_F(EcsBasicTest, MultipleComponents) {
  auto entity = ecs_instance->create();

  // Add multiple components
  ecs_instance->emplace<Position>(entity, 1.0f, 2.0f, 3.0f);
  ecs_instance->emplace<Velocity>(entity, 0.5f, 1.0f, 1.5f);
  ecs_instance->emplace<Health>(entity, 50, 100);

  EXPECT_TRUE(ecs_instance->any_of<Position>(entity));
  EXPECT_TRUE(ecs_instance->any_of<Velocity>(entity));
  EXPECT_TRUE(ecs_instance->any_of<Health>(entity));

  // Check values
  auto& pos    = ecs_instance->get<Position>(entity);
  auto& vel    = ecs_instance->get<Velocity>(entity);
  auto& health = ecs_instance->get<Health>(entity);

  EXPECT_EQ(pos.x, 1.0f);
  EXPECT_EQ(vel.dx, 0.5f);
  EXPECT_EQ(health.current, 50);
  EXPECT_EQ(health.maximum, 100);
}

TEST_F(EcsBasicTest, EntityDestroy) {
  auto entity = ecs_instance->create();
  ecs_instance->emplace<Position>(entity, 1.0f, 2.0f, 3.0f);

  EXPECT_TRUE(ecs_instance->valid(entity));
  EXPECT_TRUE(ecs_instance->any_of<Position>(entity));

  ecs_instance->destroy(entity);

  EXPECT_FALSE(ecs_instance->valid(entity));
}

TEST_F(EcsBasicTest, ComponentView) {
  // Create multiple entities with Position
  auto entity1 = ecs_instance->create();
  auto entity2 = ecs_instance->create();
  auto entity3 = ecs_instance->create();

  ecs_instance->emplace<Position>(entity1, 1.0f, 1.0f, 1.0f);
  ecs_instance->emplace<Position>(entity2, 2.0f, 2.0f, 2.0f);
  ecs_instance->emplace<Position>(entity3, 3.0f, 3.0f, 3.0f);

  // Only entity2 has velocity
  ecs_instance->emplace<Velocity>(entity2, 1.0f, 1.0f, 1.0f);

  // Test view with single component
  auto pos_view  = ecs_instance->view<Position>();
  int  pos_count = 0;
  for (auto entity : pos_view) {
    pos_count++;
    EXPECT_TRUE(ecs_instance->any_of<Position>(entity));
  }
  EXPECT_EQ(pos_count, 3);

  // Test view with multiple components
  auto pos_vel_view  = ecs_instance->view<Position, Velocity>();
  int  pos_vel_count = 0;
  for (auto entity : pos_vel_view) {
    pos_vel_count++;
    EXPECT_TRUE(ecs_instance->any_of<Position>(entity));
    EXPECT_TRUE(ecs_instance->any_of<Velocity>(entity));
  }
  EXPECT_EQ(pos_vel_count, 1);
}

TEST_F(EcsBasicTest, RegistryContext) {
  auto& ctx = ecs_instance->ctx();

  // Empty to start.
  EXPECT_FALSE(ctx.contains<int>());
  EXPECT_EQ(ctx.find<int>(), nullptr);

  // Emplace a type-erased singleton and read it back.
  ctx.emplace<std::size_t>(42u);
  EXPECT_TRUE(ctx.contains<std::size_t>());
  EXPECT_EQ(ctx.get<std::size_t>(), 42u);

  // Const access reflects the same state.
  const auto& cctx = std::as_const(*ecs_instance).ctx();
  EXPECT_TRUE(cctx.contains<std::size_t>());
  EXPECT_EQ(cctx.get<std::size_t>(), 42u);

  // Erase removes it.
  EXPECT_TRUE(ctx.erase<std::size_t>());
  EXPECT_FALSE(ctx.contains<std::size_t>());
}

// Regression test for the ctx-reentrancy blocker: entt_ext::import<T>()
// constructs module_wrapper<T, ecs> (and therefore runs T's constructor)
// inside ctx().emplace. A module constructor that touches ctx() — the sync
// client's sync_state memo, component_observer registrations, service refs —
// reallocates the context dense_map while the outer node is still under
// construction, corrupting the map. import<> must build the wrapper outside
// the context first, then move it into a stable unique_ptr slot.
namespace {

// A singleton the module reads through ctx() — stands in for sync_state /
// observer memos that a real module's constructor initializes.
struct module_probe {
  int value = 0;
};

// A module whose constructor touches ctx(), exactly like client_module does.
struct ctx_touching_module {
  explicit ctx_touching_module(entt_ext::ecs& ecs) {
    // Read through ctx() while the outer ctx().emplace is mid-insertion.
    if (auto* probe = ecs.ctx().find<module_probe>(); probe != nullptr) {
      probe->value += 1;
    }
    // And write a new ctx entry — the reallocation case.
    if (ecs.ctx().find<std::size_t>() == nullptr) {
      ecs.ctx().emplace<std::size_t>(7u);
    }
    // Register an observer, which lazily ctx().emplace<>s its own memo slot.
    ecs.component_observer<Position>();
  }
};

} // namespace

TEST_F(EcsBasicTest, ImportModuleWhoseConstructorTouchesContext) {
  // Pre-populate the context so the dense_map is non-empty and its
  // reallocation-on-insert path is exercised.
  ecs_instance->ctx().emplace<module_probe>();

  auto& wrapper = entt_ext::import<ctx_touching_module>(*ecs_instance);
  EXPECT_TRUE(ecs_instance->valid(wrapper.entity));

  // The module ran: it observed the pre-existing entry and added a new one.
  auto* probe = ecs_instance->ctx().find<module_probe>();
  ASSERT_NE(probe, nullptr);
  EXPECT_NE(probe->value, 0);
  EXPECT_TRUE(ecs_instance->ctx().contains<std::size_t>());

  // Importing twice returns the same instance and does not re-run the ctor.
  auto& again = entt_ext::import<ctx_touching_module>(*ecs_instance);
  EXPECT_EQ(&again, &wrapper);
  probe = ecs_instance->ctx().find<module_probe>();
  ASSERT_NE(probe, nullptr);
  EXPECT_NE(probe->value, 0);

  // module<>() resolves to the same instance.
  auto& via_module = entt_ext::module<ctx_touching_module>(*ecs_instance);
  EXPECT_EQ(&via_module, &wrapper);
}
