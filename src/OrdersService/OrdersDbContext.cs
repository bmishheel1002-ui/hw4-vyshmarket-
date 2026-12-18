using Microsoft.EntityFrameworkCore;

namespace OrdersService;

public sealed class OrdersDbContext(DbContextOptions<OrdersDbContext> options) : DbContext(options)
{
    public DbSet<ShopOrder> Orders => Set<ShopOrder>();
    public DbSet<OutboxMessage> Outbox => Set<OutboxMessage>();
    public DbSet<InboxMessage> Inbox => Set<InboxMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ShopOrder>(entity =>
        {
            entity.ToTable("orders");
            entity.HasKey(order => order.Id);
            entity.HasIndex(order => new { order.UserId, order.CreatedAt });
            entity.Property(order => order.Amount).HasPrecision(18, 2);
            entity.Property(order => order.Status).HasMaxLength(20).IsRequired();
            entity.Property(order => order.Description).HasMaxLength(500).IsRequired();
        });

        modelBuilder.Entity<OutboxMessage>(entity =>
        {
            entity.ToTable("orders_outbox");
            entity.HasKey(message => message.MessageId);
            entity.HasIndex(message => new { message.PublishedAt, message.CreatedAt });
        });

        modelBuilder.Entity<InboxMessage>(entity =>
        {
            entity.ToTable("orders_inbox");
            entity.HasKey(message => message.MessageId);
        });
    }
}
